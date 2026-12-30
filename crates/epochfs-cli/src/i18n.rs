//! Language selection and terminal diagnostics. JSON and forwarded child output bypass this layer.

use std::sync::OnceLock;

use clap::ValueEnum;
use epochfs_core::model::EpochError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Lang {
    En,
    Zh,
}

static LANG: OnceLock<Lang> = OnceLock::new();

pub fn set_language(explicit: Option<Lang>) {
    LANG.get_or_init(|| {
        explicit.unwrap_or_else(|| {
            std::env::var("EPOCHFS_LANG")
                .ok()
                .filter(|v| {
                    let lower = v.trim().to_ascii_lowercase();
                    lower == "zh" || lower.starts_with("zh_") || lower.starts_with("zh-")
                })
                .map_or(Lang::En, |_| Lang::Zh)
        })
    });
}

pub fn chinese() -> bool {
    LANG.get() == Some(&Lang::Zh)
}

// Keep both templates type-checked and never translate interpolated paths, notes or IDs.
macro_rules! localized {
    ($op:ident, $en:literal, $zh:literal $(, $arg:expr)* $(,)?) => {
        if $crate::i18n::chinese() {
            $op!($zh $(, $arg)*)
        } else {
            $op!($en $(, $arg)*)
        }
    };
}

pub fn print_cli_error(err: &anyhow::Error) {
    if chinese() {
        eprintln!("{}", chinese_error(err));
    } else {
        eprintln!("error: {err:#}");
    }
}

// The Linux adapter and daemon sometimes carry only a formatted OS error.
#[cfg(target_os = "linux")]
fn linux_errno(err: &anyhow::Error) -> Option<i32> {
    for cause in err.chain() {
        if let Some(code) = cause
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::raw_os_error)
        {
            return Some(code);
        }
        let msg = cause.to_string();
        if let Some((_, suffix)) = msg.rsplit_once("(os error ")
            && let Some(code) = suffix.strip_suffix(')').and_then(|n| n.parse().ok())
        {
            return Some(code);
        }
    }
    let msg = err.root_cause().to_string();
    if msg.contains("not a directory") {
        Some(20)
    } else if msg.contains("must be an empty directory") {
        Some(39)
    } else if msg.contains("active in-flight writable handle(s) block")
        || msg.contains("currently mounted")
        || msg.contains("lock is held")
        || msg.contains("git lock present at")
        || msg.contains("workspace state dir is locked by another epochfs process")
        || msg.contains("Device or resource busy")
        || msg.contains("cannot remove busy view")
        || msg.contains("open file handles remain active")
    {
        Some(16)
    } else if msg.contains("No such file or directory")
        || msg.contains("failed to chdir to")
        || msg.contains("bad mount point")
        || msg.starts_with("not found: ")
        || msg.contains("not found")
        || msg.contains("no matching claims")
        || msg.starts_with("no EpochFS workspace found")
        || msg.contains("is not currently mounted (missing '")
        || msg.ends_with("path does not exist")
        || msg.ends_with("does not exist; run `epochfs fork` first")
    {
        Some(2)
    } else if msg.starts_with("conflict detected on") && msg.contains("already exists") {
        Some(17)
    } else if msg.starts_with("invalid argument: ") || msg.starts_with("--passthrough requires ") {
        Some(22)
    } else {
        None
    }
}

#[cfg(windows)]
fn windows_chinese_error(err: &anyhow::Error) -> Option<String> {
    use std::io::ErrorKind;

    for cause in err.chain() {
        if let Some(io_err) = cause.downcast_ref::<std::io::Error>() {
            if let Some(code) = io_err.raw_os_error() {
                let reason = match code {
                    2 | 3 | 15 => "找不到指定的文件或路径",
                    5 | 19 => "访问被拒绝，请检查文件权限或只读属性",
                    32 | 33 => "文件或锁正被其他进程占用，请关闭占用程序后重试",
                    112 => "磁盘空间不足",
                    123 | 161 => "文件名、目录名或路径格式无效",
                    145 => "目录非空",
                    183 | 80 => "指定的目标已存在",
                    206 => "文件名或路径过长",
                    267 => "指定路径不是目录",
                    1314 => "权限不足（在 Windows 上创建符号链接需管理员权限或开启开发者模式）",
                    _ => "",
                };
                if !reason.is_empty() {
                    return Some(format!(
                        "错误：{reason}（Windows 错误码: {code}）\n{err:#}"
                    ));
                }
            }
            let kind_reason = match io_err.kind() {
                ErrorKind::NotFound => Some("找不到指定的文件或路径"),
                ErrorKind::PermissionDenied => Some("访问被拒绝，请检查文件权限"),
                ErrorKind::AlreadyExists => Some("指定的目标已存在"),
                ErrorKind::DirectoryNotEmpty => Some("目录非空"),
                ErrorKind::NotADirectory => Some("指定路径不是目录"),
                ErrorKind::IsADirectory => Some("指定路径是目录"),
                ErrorKind::InvalidInput | ErrorKind::InvalidFilename => Some("参数或文件名无效"),
                ErrorKind::Unsupported => Some("当前平台暂不支持此操作"),
                _ => None,
            };
            if let Some(reason) = kind_reason {
                return Some(format!("错误：{reason}，详细信息如下\n{err:#}"));
            }
        }
    }

    let msg = err.root_cause().to_string();
    if msg.contains("is only supported on Linux") || msg.contains("are only supported on Linux") {
        return Some(format!(
            "错误：此 FUSE 挂载相关子命令仅支持 Linux 平台（Windows 离线控制面命令可直接运行）\n{err:#}"
        ));
    }
    if msg.contains("workspace state dir is locked")
        || msg.contains("lock is held")
        || msg.contains("active in-flight writable handle")
    {
        return Some(format!(
            "错误：工作区锁正被占用或存在未关闭写入句柄，请稍后重试\n{err:#}"
        ));
    }
    None
}

fn chinese_error(err: &anyhow::Error) -> String {
    #[cfg(windows)]
    if let Some(msg) = windows_chinese_error(err) {
        return msg;
    }
    #[cfg(target_os = "linux")]
    if let Some(code) = linux_errno(err) {
        let msg = err.root_cause().to_string();
        let (name, reason) = match code {
            1 => ("EPERM", "当前用户无权执行此操作"),
            2 if msg.contains("invalid mountpoint")
                || msg.contains("bad mount point")
                || msg.contains("failed to chdir to")
                || (msg.contains("No such file or directory") && !msg.contains("(os error "))
                || (msg.contains("fusermount3") && msg.contains("not found in /etc/mtab")) =>
            {
                ("ENOENT", "指定的挂载目录不存在")
            }
            2 if msg.contains("is not currently mounted") => {
                ("ENOENT", "分支尚未挂载，请先运行 epochfs mount")
            }
            2 => ("ENOENT", "找不到指定的路径或工作区记录"),
            5 => ("EIO", "读写失败"),
            11 => (
                "EAGAIN",
                "资源暂不可用，若发生并发写入冲突，请重新读取后再试",
            ),
            13 => ("EACCES", "访问被拒绝，请检查文件权限"),
            16 if msg.contains("active in-flight writable handle") => (
                "EBUSY",
                "工作区存在未关闭的写入句柄，请先关闭文件或添加 --force 强制执行",
            ),
            16 => ("EBUSY", "资源正被占用，请稍后重试"),
            17 => ("EEXIST", "指定的名称已存在"),
            20 => ("ENOTDIR", "指定路径不是目录"),
            21 => ("EISDIR", "指定路径是目录"),
            22 if msg.starts_with("--passthrough requires") => {
                ("EINVAL", "透传模式要求属性缓存时间为 0")
            }
            22 => ("EINVAL", "参数无效"),
            28 => ("ENOSPC", "磁盘空间不足"),
            30 => ("EROFS", "文件系统只读"),
            36 => ("ENAMETOOLONG", "文件名或路径过长"),
            39 => ("ENOTEMPTY", "目录非空"),
            107 => ("ENOTCONN", "挂载连接已断开"),
            111 => ("ECONNREFUSED", "无法连接守护进程，请检查工作区挂载状态"),
            116 => ("ESTALE", "文件句柄已过期，请重新打开文件"),
            _ => return format!("错误：系统调用失败（errno={code}）\n{err:#}"),
        };
        return format!("错误：{reason}（系统错误码: {name}, errno={code}）\n{err:#}");
    }
    let reason = match err.downcast_ref::<EpochError>() {
        Some(EpochError::Conflict(_)) => "操作冲突",
        Some(EpochError::Storage(_)) => "存储操作失败",
        Some(EpochError::InvalidPath { .. }) => "路径无效",
        Some(EpochError::NotFound(_)) => "找不到指定的记录",
        _ => "操作失败",
    };
    format!("错误：{reason}，详细信息如下\n{err:#}")
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn errno_survives_context_and_daemon_transport() {
        for (code, name) in [
            (2, "ENOENT"),
            (11, "EAGAIN"),
            (16, "EBUSY"),
            (116, "ESTALE"),
        ] {
            let err = anyhow::Error::new(EpochError::Io(std::io::Error::from_raw_os_error(code)))
                .context("test");
            let expected = format!("系统错误码: {name}, errno={code}");
            assert!(chinese_error(&err).contains(&expected));
            assert!(
                chinese_error(&anyhow::anyhow!(err.root_cause().to_string())).contains(&expected)
            );
        }
        let busy = EpochError::Conflict("active in-flight writable handle(s) block restore".into());
        let text = chinese_error(&anyhow::anyhow!(busy.to_string()));
        assert!(text.contains("EBUSY, errno=16"));
        assert!(text.contains("--force"));

        let not_dir = EpochError::InvalidArgument("mountpoint is not a directory: /tmp/f".into());
        assert!(chinese_error(&anyhow::Error::new(not_dir)).contains("ENOTDIR, errno=20"));

        let non_empty =
            EpochError::InvalidArgument("mountpoint must be an empty directory: /tmp/d".into());
        assert!(chinese_error(&anyhow::Error::new(non_empty)).contains("ENOTEMPTY, errno=39"));

        assert!(
            chinese_error(&anyhow::anyhow!("conflict 'cfl-999' not found"))
                .contains("ENOENT, errno=2")
        );
        assert!(
            chinese_error(&anyhow::anyhow!(
                "workspace is currently mounted (branch 'main' daemon is live)"
            ))
            .contains("EBUSY, errno=16")
        );
        assert!(
            chinese_error(&anyhow::anyhow!(
                "platform error: fusermount3 -u '/tmp/mnt' failed: fusermount3: failed to unmount /tmp/mnt: Device or resource busy"
            ))
            .contains("（系统错误码: EBUSY, errno=16）")
        );
        assert!(
            chinese_error(&anyhow::anyhow!(
                "cannot remove busy view 'v-s1' at '/tmp/v-s1': platform error: fusermount3 -u '/tmp/v-s1' failed"
            ))
            .contains("（系统错误码: EBUSY, errno=16）")
        );
        for missing_msg in [
            "platform error: fusermount3 -u '/tmp/missing' failed: fusermount3: failed to chdir to /tmp/missing: No such file or directory",
            "platform error: fusermount3 -u '/tmp/missing/leaf' failed: fusermount3: bad mount point /tmp/missing/leaf: No such file or directory",
            "platform error: fusermount3 -u '/tmp/missing' failed: fusermount3: entry for /tmp/missing not found in /etc/mtab",
        ] {
            let rendered = chinese_error(&anyhow::anyhow!(missing_msg));
            assert!(
                rendered.contains("指定的挂载目录不存在（系统错误码: ENOENT, errno=2）"),
                "{rendered}"
            );
        }
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;

    #[test]
    fn windows_chinese_error_maps_win32_codes_kinds_and_linux_only_commands() {
        let access = anyhow::Error::new(EpochError::Io(std::io::Error::from_raw_os_error(5)));
        assert!(chinese_error(&access).contains("Windows 错误码: 5"));

        let sharing = anyhow::Error::new(EpochError::Io(std::io::Error::from_raw_os_error(32)));
        assert!(chinese_error(&sharing).contains("正被其他进程占用"));

        let priv_err = anyhow::Error::new(EpochError::Io(std::io::Error::from_raw_os_error(1314)));
        assert!(chinese_error(&priv_err).contains("开发者模式"));

        let not_found = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::NotFound));
        assert!(chinese_error(&not_found).contains("找不到指定的文件或路径"));

        let linux_only = anyhow::anyhow!("FUSE mount (`epochfs mount`) is only supported on Linux");
        assert!(chinese_error(&linux_only).contains("仅支持 Linux 平台"));
    }
}

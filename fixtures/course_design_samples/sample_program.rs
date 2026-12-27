//! EpochFS 课程设计标准样本程序（Rust 版，验收用例 TC-CD-1）
//!
//! 与 `sample_program.c` 功能、命令行参数、标准输出完全一致：
//!   - `--mode inplace`：原地覆写（create/truncate -> write_all -> flush）
//!   - `--mode atomic` ：先写 `<output>.tmp.<pid>` 并 `sync_all`，再 `rename` 替换目标文件
//!
//! 编译：
//!   rustc --edition 2021 -O sample_program.rs -o sample_program_rs
//! 运行：
//!   ./sample_program_rs --mode inplace --output out.txt
//!   ./sample_program_rs --mode atomic  --output out.txt
//!
//! 标准输出不包含文件路径、PID 等环境相关信息，便于在普通目录与挂载目录两侧逐字节比对：
//!   EpochFS TC-CD-1 sample program
//!   mode=<inplace|atomic>
//!   bytes=<payload length>
//!   fnv1a64=0x<16 位小写十六进制>

use std::env;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::process;

const DEFAULT_TEXT: &str = "EpochFS-CourseDesign-Sample-v1\n";
const DEFAULT_OUTPUT: &str = "sample_output.txt";

const USAGE: &str = "\
Usage: sample_program [--mode <inplace|atomic>] [--output <path>] [--text <text>]

Options:
  -m, --mode <mode>     Save mode: inplace (default) or atomic (temp file + rename)
  -o, --output <path>   Output file (default: sample_output.txt)
  -t, --text <text>     Payload text (default: EpochFS-CourseDesign-Sample-v1 followed by a newline)
  -h, --help            Show this help message

Long options also accept the --option=value form.
";

struct Options {
    mode: String,
    output: String,
    text: String,
}

fn parse_args() -> Result<Option<Options>, String> {
    let mut opts = Options {
        mode: String::from("inplace"),
        output: String::from(DEFAULT_OUTPUT),
        text: String::from(DEFAULT_TEXT),
    };
    let args: Vec<String> = env::args().skip(1).collect();
    let mut i = 0usize;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "-h" | "--help" => {
                print!("{}", USAGE);
                return Ok(None);
            }
            "-m" | "--mode" => {
                i += 1;
                let value = args
                    .get(i)
                    .ok_or_else(|| String::from("--mode requires a value"))?;
                opts.mode = value.clone();
            }
            "-o" | "--output" => {
                i += 1;
                let value = args
                    .get(i)
                    .ok_or_else(|| String::from("--output requires a non-empty value"))?;
                if value.is_empty() {
                    return Err(String::from("--output requires a non-empty value"));
                }
                opts.output = value.clone();
            }
            "-t" | "--text" => {
                i += 1;
                let value = args
                    .get(i)
                    .ok_or_else(|| String::from("--text requires a value"))?;
                opts.text = value.clone();
            }
            _ if arg.starts_with("--mode=") => {
                opts.mode = String::from(&arg["--mode=".len()..]);
            }
            _ if arg.starts_with("--output=") => {
                let value = &arg["--output=".len()..];
                if value.is_empty() {
                    return Err(String::from("--output requires a non-empty value"));
                }
                opts.output = String::from(value);
            }
            _ if arg.starts_with("--text=") => {
                opts.text = String::from(&arg["--text=".len()..]);
            }
            _ if arg.starts_with('-') && arg.len() > 1 => {
                return Err(format!("unknown option '{}'", arg));
            }
            _ => return Err(format!("unexpected argument '{}'", arg)),
        }
        i += 1;
    }
    Ok(Some(opts))
}

fn fnv1a64(data: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in data {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn close_checked(file: fs::File) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::io::IntoRawFd;
        extern "C" {
            fn close(fd: i32) -> i32;
        }
        let fd = file.into_raw_fd();
        if unsafe { close(fd) } != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    #[cfg(not(unix))]
    {
        file.sync_all()?;
    }
    Ok(())
}

fn save_inplace(path: &str, payload: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)?;
    file.write_all(payload)?;
    close_checked(file)
}

fn save_atomic(path: &str, payload: &[u8]) -> io::Result<()> {
    let tmp = format!("{}.tmp.{}", path, process::id());
    let result = (|| -> io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        file.write_all(payload)?;
        file.sync_all()?;
        close_checked(file)?;
        fs::rename(&tmp, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

fn main() {
    let opts = match parse_args() {
        Ok(Some(opts)) => opts,
        Ok(None) => return,
        Err(message) => {
            eprintln!("error: {}", message);
            eprint!("{}", USAGE);
            process::exit(2);
        }
    };

    let atomic = match opts.mode.as_str() {
        "inplace" => false,
        "atomic" => true,
        other => {
            eprintln!(
                "error: unknown mode '{}' (expected inplace or atomic)",
                other
            );
            process::exit(2);
        }
    };

    let payload = opts.text.as_bytes();
    let saved = if atomic {
        save_atomic(&opts.output, payload)
    } else {
        save_inplace(&opts.output, payload)
    };
    if let Err(err) = saved {
        eprintln!("error: {}", err);
        process::exit(1);
    }

    println!("EpochFS TC-CD-1 sample program");
    println!("mode={}", opts.mode);
    println!("bytes={}", payload.len());
    println!("fnv1a64=0x{:016x}", fnv1a64(payload));
}

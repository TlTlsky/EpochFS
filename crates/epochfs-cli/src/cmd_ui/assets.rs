//! The workbench page and its static files.
//!
//! Every file is compiled into the binary, so the page works offline. Only the paths listed in
//! `ASSETS` exist, also with `--dev-assets`, so a request can never name another file.

use std::fs;

use super::{HttpResponse, UiAppState, escape_html_attr};

struct Asset {
    /// Path below `assets/ui/`, which is also the URL path without its leading slash.
    name: &'static str,
    bytes: &'static [u8],
}

macro_rules! assets {
    ($($name:literal),* $(,)?) => {
        &[$(Asset {
            name: $name,
            bytes: include_bytes!(concat!("../../assets/ui/", $name)),
        }),*]
    };
}

const INDEX: &str = "index.html";

/// To add a file: put it in `assets/ui/`, list it here and, for a script or stylesheet, load it
/// in `index.html`.
const ASSETS: &[Asset] = assets![
    "index.html",
    "favicon.png",
    "tokens.css",
    "components.css",
    "layout.css",
    "legacy.css",
    "shell.css",
    "diff.css",
    "branch-graph.css",
    "view-timeline.css",
    "view-conflicts.css",
    "view-claims.css",
    "view-checkpoints.css",
    "view-merge.css",
    "theme.js",
    "core.js",
    "components.js",
    "diff.js",
    "branch-graph.js",
    "view-timeline.js",
    "view-conflicts.js",
    "view-claims.js",
    "view-checkpoints.js",
    "view-merge.js",
    "shell.js",
    "fonts/OFL.txt",
    "fonts/barlow-semi-condensed-latin-400-normal.woff2",
    "fonts/barlow-semi-condensed-latin-600-normal.woff2",
    "fonts/ibm-plex-mono-latin-400-normal.woff2",
];

fn content_type(name: &str) -> &'static str {
    match name.rsplit('.').next() {
        Some("html") => "text/html; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("js") => "application/javascript; charset=utf-8",
        Some("png") => "image/png",
        Some("woff2") => "font/woff2",
        _ => "text/plain; charset=utf-8",
    }
}

pub(super) fn serve(app: &UiAppState, path: &str) -> HttpResponse {
    let name = match path {
        "/" => INDEX,
        // Browsers ask for it unprompted; the page names its icon itself.
        "/favicon.ico" => return HttpResponse::empty(204),
        _ => path.trim_start_matches('/'),
    };
    let Some(asset) = ASSETS.iter().find(|a| a.name == name) else {
        return HttpResponse::json_error(404, format!("未找到页面资源：{path}"));
    };
    let body = match &app.dev_assets {
        Some(dir) => match fs::read(dir.join(asset.name)) {
            Ok(bytes) => bytes,
            Err(e) => {
                return HttpResponse::json_error(
                    500,
                    format!("读取 --dev-assets {} 失败：{e}", asset.name),
                );
            }
        },
        None => asset.bytes.to_vec(),
    };
    let body = if asset.name == INDEX {
        let html = String::from_utf8_lossy(&body);
        inject_bootstrap(&html, &app.csrf_token, &app.default_branch).into_bytes()
    } else {
        body
    };
    HttpResponse::text(200, content_type(asset.name), body)
}

fn inject_bootstrap(raw_html: &str, csrf_token: &str, default_branch: &str) -> String {
    let esc_token = escape_html_attr(csrf_token);
    let esc_branch = escape_html_attr(default_branch);
    let mut html = raw_html
        .replace("{{EPOCHFS_UI_TOKEN}}", &esc_token)
        .replace("{{EPOCHFS_DEFAULT_BRANCH}}", &esc_branch);

    if !html.contains("epochfs-ui-token")
        && let Some(pos) = html.find("</head>")
    {
        let meta_tags = format!(
            "  <meta name=\"epochfs-ui-token\" content=\"{esc_token}\">\n  <meta name=\"epochfs-default-branch\" content=\"{esc_branch}\">\n"
        );
        html.insert_str(pos, &meta_tags);
    }
    html
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::Path;

    use super::*;

    fn text_assets() -> impl Iterator<Item = (&'static str, &'static str)> {
        ASSETS
            .iter()
            .filter(|a| [".html", ".css", ".js"].iter().any(|e| a.name.ends_with(e)))
            .map(|a| (a.name, std::str::from_utf8(a.bytes).expect("UTF-8 asset")))
    }

    #[test]
    fn embedded_static_assets_contain_zero_external_http_urls() {
        for (name, content) in text_assets() {
            assert!(
                !content.contains("http://") && !content.contains("https://"),
                "embedded asset '{name}' must not contain any external http(s) URL"
            );
        }
    }

    /// A file that is loaded but not listed gives a 404; one that is listed but not loaded is
    /// dead weight in the binary.
    #[test]
    fn index_loads_exactly_the_listed_scripts_and_stylesheets() {
        let index = text_assets().find(|(n, _)| *n == INDEX).unwrap().1;
        let loaded: BTreeSet<_> = ["src=\"/", "rel=\"stylesheet\" href=\"/"]
            .iter()
            .flat_map(|attr| index.split(attr).skip(1))
            .filter_map(|rest| rest.split('"').next())
            .collect();
        let listed: BTreeSet<_> = text_assets()
            .map(|(name, _)| name)
            .filter(|name| *name != INDEX)
            .collect();
        assert_eq!(loaded, listed);
    }

    #[test]
    fn asset_directory_holds_only_listed_files() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("assets/ui");
        for dir in ["", "fonts/"] {
            for entry in fs::read_dir(root.join(dir)).unwrap() {
                let entry = entry.unwrap();
                let name = format!("{dir}{}", entry.file_name().to_string_lossy());
                if entry.file_type().unwrap().is_file() && name != "README.md" {
                    assert!(
                        ASSETS.iter().any(|a| a.name == name),
                        "{name} is not listed"
                    );
                }
            }
        }
    }

    /// Both themes stay consistent only while every colour comes from `tokens.css`.
    #[test]
    fn colours_are_defined_only_in_tokens_css() {
        for (name, css) in text_assets().filter(|(n, _)| n.ends_with(".css") && *n != "tokens.css")
        {
            for (i, line) in css.lines().enumerate() {
                let hex = line.split('#').skip(1).any(|rest| {
                    let word: String = rest
                        .chars()
                        .take_while(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
                        .collect();
                    matches!(word.len(), 3 | 4 | 6 | 8)
                        && word.chars().all(|c| c.is_ascii_hexdigit())
                });
                let function = ["rgb(", "rgba(", "hsl(", "oklch(", "light-dark("]
                    .iter()
                    .any(|f| line.contains(f));
                assert!(
                    !hex && !function,
                    "{name}:{} sets a colour; add a token to tokens.css instead: {line}",
                    i + 1
                );
            }
        }
    }
}

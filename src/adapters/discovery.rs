//! Finds installed CLIs by reading the file system only. Never starts a program.

use super::antigravity::{AntigravityDiscovery, discover_native_cli, is_valid_native_executable};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::path::{Path, PathBuf};

pub const CODEX_PATH_ENV: &str = "BATONLOOM_CODEX_PATH";
pub const ANTIGRAVITY_PATH_ENV: &str = "BATONLOOM_AGY_PATH";
pub const CODEX_INSTALL_HINT: &str = "Install it with `bun add -g @openai/codex` or `npm install -g @openai/codex`, then run `codex login`.";

/// Environment values used for discovery, separated so tests do not change the process environment.
#[derive(Debug, Default, Clone)]
pub struct DiscoveryEnv {
    pub override_path: Option<OsString>,
    pub path: Option<OsString>,
    pub home: Option<PathBuf>,
    pub bun_install: Option<PathBuf>,
    pub app_data: Option<PathBuf>,
    pub local_app_data: Option<PathBuf>,
    pub store_codex: Vec<PathBuf>,
}

impl DiscoveryEnv {
    fn from_process(override_key: &str) -> Self {
        let dir = |key: &str| {
            std::env::var_os(key)
                .map(PathBuf::from)
                .filter(|p| p.is_absolute())
        };
        Self {
            override_path: std::env::var_os(override_key).filter(|v| !v.is_empty()),
            path: std::env::var_os("PATH"),
            home: dir(if cfg!(windows) { "USERPROFILE" } else { "HOME" }),
            bun_install: dir("BUN_INSTALL"),
            app_data: dir("APPDATA"),
            local_app_data: dir("LOCALAPPDATA"),
            store_codex: Vec::new(),
        }
    }
}

fn found(path: &Path) -> AntigravityDiscovery {
    let canon = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    AntigravityDiscovery {
        available: true,
        executable_path: Some(canon.to_string_lossy().into_owned()),
        reason: None,
    }
}

fn missing(reason: String) -> AntigravityDiscovery {
    AntigravityDiscovery {
        available: false,
        executable_path: None,
        reason: Some(reason),
    }
}

/// An explicit path that does not work is reported, never replaced by another installation.
fn from_override(value: &OsStr, key: &str) -> AntigravityDiscovery {
    let path = Path::new(value);
    if path.is_absolute() && is_valid_native_executable(path) && !is_script(path) {
        found(path)
    } else {
        missing(format!(
            "{key} must be the absolute path of a native executable."
        ))
    }
}

pub fn discover_antigravity_executable() -> AntigravityDiscovery {
    discover_antigravity(&DiscoveryEnv::from_process(ANTIGRAVITY_PATH_ENV))
}

pub fn discover_antigravity(env: &DiscoveryEnv) -> AntigravityDiscovery {
    if let Some(value) = &env.override_path {
        return from_override(value, ANTIGRAVITY_PATH_ENV);
    }
    let on_path = discover_native_cli(env.path.as_deref(), "agy", "Antigravity CLI (agy)");
    if on_path.available {
        return on_path;
    }
    let name = if cfg!(windows) { "agy.exe" } else { "agy" };
    let known = [
        env.local_app_data
            .as_ref()
            .map(|d| d.join("agy").join("bin")),
        env.home.as_ref().map(|d| d.join(".local").join("bin")),
    ];
    known
        .into_iter()
        .flatten()
        .map(|dir| dir.join(name))
        .find(|p| is_valid_native_executable(p))
        .map_or(on_path, |p| found(&p))
}

pub fn discover_codex_executable() -> AntigravityDiscovery {
    let mut env = DiscoveryEnv::from_process(CODEX_PATH_ENV);
    env.store_codex = store::codex_executables();
    discover_codex(&env)
}

pub fn discover_codex(env: &DiscoveryEnv) -> AntigravityDiscovery {
    if let Some(value) = &env.override_path {
        return from_override(value, CODEX_PATH_ENV);
    }
    let mut dirs: Vec<PathBuf> = env
        .path
        .as_deref()
        .map(|raw| std::env::split_paths(raw).collect())
        .unwrap_or_default();
    dirs.extend(env.bun_install.as_ref().map(|d| d.join("bin")));
    if let Some(home) = &env.home {
        dirs.push(home.join(".bun").join("bin"));
        dirs.push(home.join(".local").join("bin"));
    }
    dirs.extend(env.app_data.as_ref().map(|d| d.join("npm")));

    let mut saw_wrapper = false;
    for dir in dirs.iter().filter(|d| d.is_absolute()) {
        match codex_in_dir(dir) {
            Candidate::Native(path) => return found(&path),
            Candidate::BrokenWrapper => saw_wrapper = true,
            Candidate::None => {}
        }
    }
    if let Some(path) = env
        .store_codex
        .iter()
        .find(|p| is_valid_native_executable(p))
    {
        return found(path);
    }
    missing(if saw_wrapper {
        format!(
            "A Codex launcher was found, but its native program is missing. Reinstall Codex. {CODEX_INSTALL_HINT}"
        )
    } else {
        format!("Codex CLI was not found. {CODEX_INSTALL_HINT}")
    })
}

enum Candidate {
    Native(PathBuf),
    BrokenWrapper,
    None,
}

/// npm and bun install a launcher that needs Node. BatonLoom starts the native program next to it.
fn codex_in_dir(dir: &Path) -> Candidate {
    let launcher = if cfg!(windows) {
        ["codex.exe", "codex.cmd", "codex.bat"]
            .iter()
            .map(|n| dir.join(n))
            .find(|p| p.is_file())
    } else {
        Some(dir.join("codex")).filter(|p| p.is_file())
    };
    let Some(launcher) = launcher else {
        return Candidate::None;
    };
    // bun on Windows writes codex.exe as a small launcher with a codex.bunx file beside it.
    let is_wrapper = is_script(&launcher) || dir.join("codex.bunx").is_file();
    if !is_wrapper && is_valid_native_executable(&launcher) {
        return Candidate::Native(launcher);
    }

    let mut packages = Vec::new();
    if let Ok(real) = fs::canonicalize(&launcher)
        && let Some(package) = real.parent().and_then(Path::parent)
    {
        packages.push(package.to_path_buf());
    }
    let scoped = |root: PathBuf| root.join("node_modules").join("@openai").join("codex");
    packages.push(scoped(dir.to_path_buf()));
    if let Some(parent) = dir.parent() {
        packages.push(scoped(parent.join("install").join("global")));
    }
    packages
        .iter()
        .find_map(|p| native_in_package(p))
        .map_or(Candidate::BrokenWrapper, Candidate::Native)
}

fn native_in_package(package: &Path) -> Option<PathBuf> {
    let (platform, triple) = codex_platform()?;
    let package = fs::canonicalize(package).ok()?;
    let name = format!("codex-{platform}");
    let program = if cfg!(windows) { "codex.exe" } else { "codex" };
    [
        package.join("node_modules").join("@openai").join(&name),
        package.parent()?.join(&name),
        package.clone(),
    ]
    .into_iter()
    .map(|root| root.join("vendor").join(triple).join("bin").join(program))
    .find(|p| is_valid_native_executable(p) && !is_script(p))
}

fn codex_platform() -> Option<(&'static str, &'static str)> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => Some(("linux-x64", "x86_64-unknown-linux-musl")),
        ("linux", "aarch64") => Some(("linux-arm64", "aarch64-unknown-linux-musl")),
        ("macos", "x86_64") => Some(("darwin-x64", "x86_64-apple-darwin")),
        ("macos", "aarch64") => Some(("darwin-arm64", "aarch64-apple-darwin")),
        ("windows", "x86_64") => Some(("win32-x64", "x86_64-pc-windows-msvc")),
        ("windows", "aarch64") => Some(("win32-arm64", "aarch64-pc-windows-msvc")),
        _ => None,
    }
}

fn is_script(path: &Path) -> bool {
    use std::io::Read;
    let extension = path.extension().map(|e| e.to_ascii_lowercase());
    if matches!(
        extension.as_deref().and_then(OsStr::to_str),
        Some("cmd" | "bat" | "js" | "mjs" | "cjs" | "sh" | "ps1")
    ) {
        return true;
    }
    let mut head = [0u8; 2];
    fs::File::open(path)
        .and_then(|mut f| f.read_exact(&mut head))
        .is_ok_and(|()| &head == b"#!")
}

#[cfg(not(windows))]
mod store {
    pub fn codex_executables() -> Vec<std::path::PathBuf> {
        Vec::new()
    }
}

/// The Codex app from Microsoft Store has no `codex` alias, so its folder is read from the registry.
#[cfg(windows)]
mod store {
    use std::path::PathBuf;
    use std::ptr;
    use windows_sys::Win32::Foundation::ERROR_SUCCESS;
    use windows_sys::Win32::System::Registry::{
        HKEY, HKEY_CURRENT_USER, KEY_READ, RRF_RT_REG_SZ, RegCloseKey, RegEnumKeyExW, RegGetValueW,
        RegOpenKeyExW,
    };

    const PACKAGES: &str = r"Software\Classes\Local Settings\Software\Microsoft\Windows\CurrentVersion\AppModel\Repository\Packages";
    const MAX_PACKAGES: u32 = 8192;

    fn wide(s: &str) -> Vec<u16> {
        s.encode_utf16().chain([0]).collect()
    }

    pub fn codex_executables() -> Vec<PathBuf> {
        let mut key: HKEY = ptr::null_mut();
        let path = wide(PACKAGES);
        // SAFETY: `path` is NUL-terminated and `key` is a valid out pointer.
        if unsafe { RegOpenKeyExW(HKEY_CURRENT_USER, path.as_ptr(), 0, KEY_READ, &mut key) }
            != ERROR_SUCCESS
        {
            return Vec::new();
        }
        let mut out = Vec::new();
        for index in 0..MAX_PACKAGES {
            let mut name = [0u16; 256];
            let mut len = name.len() as u32;
            // SAFETY: `name` and `len` describe one writable buffer; optional outputs are null.
            let rc = unsafe {
                RegEnumKeyExW(
                    key,
                    index,
                    name.as_mut_ptr(),
                    &mut len,
                    ptr::null(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                )
            };
            if rc != ERROR_SUCCESS {
                break;
            }
            let package = String::from_utf16_lossy(&name[..len as usize]);
            if package.starts_with("OpenAI.Codex_")
                && package.ends_with("__2p2nqsd0c76g0")
                && let Some(root) = package_root(key, &name)
            {
                out.push(root.join("app").join("resources").join("codex.exe"));
            }
        }
        // SAFETY: `key` was opened above and is closed once.
        unsafe { RegCloseKey(key) };
        out
    }

    fn package_root(key: HKEY, subkey: &[u16; 256]) -> Option<PathBuf> {
        let value = wide("PackageRootFolder");
        let mut data = [0u16; 1024];
        let mut bytes = std::mem::size_of_val(&data) as u32;
        // SAFETY: strings are NUL-terminated and `bytes` is the size of `data`.
        let rc = unsafe {
            RegGetValueW(
                key,
                subkey.as_ptr(),
                value.as_ptr(),
                RRF_RT_REG_SZ,
                ptr::null_mut(),
                data.as_mut_ptr().cast(),
                &mut bytes,
            )
        };
        let end = data.iter().position(|c| *c == 0)?;
        (rc == ERROR_SUCCESS && end > 0)
            .then(|| PathBuf::from(String::from_utf16_lossy(&data[..end])))
            .filter(|p| p.is_absolute())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Temp(PathBuf);
    impl Temp {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("bl-disc-{}-{name}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            Self(fs::canonicalize(dir).unwrap())
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write(path: &Path, content: &[u8]) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    fn native(root: &Path) -> PathBuf {
        let (_, triple) = codex_platform().unwrap();
        let name = if cfg!(windows) { "codex.exe" } else { "codex" };
        let path = root.join("vendor").join(triple).join("bin").join(name);
        write(&path, b"native program");
        path
    }

    fn assert_found(got: &AntigravityDiscovery, want: &Path) {
        let want = fs::canonicalize(want).unwrap();
        assert_eq!(got.executable_path.as_deref(), want.to_str(), "{got:?}");
    }

    #[test]
    fn bun_layout_is_found_without_path_and_resolves_to_the_native_program() {
        let t = Temp::new("bun");
        let modules = t.0.join(".bun/install/global/node_modules/@openai");
        let js = modules.join("codex/bin/codex.js");
        write(&js, b"#!/usr/bin/env node\n");
        let want = native(&modules.join(format!("codex-{}", codex_platform().unwrap().0)));
        let bin = t.0.join(".bun/bin");
        fs::create_dir_all(&bin).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&js, bin.join("codex")).unwrap();
        #[cfg(windows)]
        {
            write(&bin.join("codex.exe"), b"bun launcher");
            write(&bin.join("codex.bunx"), b"");
        }
        let env = DiscoveryEnv {
            home: Some(t.0.clone()),
            ..Default::default()
        };
        assert_found(&discover_codex(&env), &want);

        fs::remove_file(&want).unwrap();
        let broken = discover_codex(&env);
        assert!(!broken.available);
        assert!(broken.reason.unwrap().contains("bun add -g @openai/codex"));
    }

    #[test]
    fn npm_nested_layout_resolves_to_the_native_program() {
        let t = Temp::new("npm");
        let (bin, modules) = if cfg!(windows) {
            (t.0.join("npm"), t.0.join("npm/node_modules"))
        } else {
            (t.0.join("bin"), t.0.join("lib/node_modules"))
        };
        let package = modules.join("@openai/codex");
        let js = package.join("bin/codex.js");
        write(&js, b"#!/usr/bin/env node\n");
        let platform = format!("codex-{}", codex_platform().unwrap().0);
        let want = native(&package.join("node_modules/@openai").join(platform));
        fs::create_dir_all(&bin).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&js, bin.join("codex")).unwrap();
        #[cfg(windows)]
        write(&bin.join("codex.cmd"), b"@echo off\r\n");
        let env = DiscoveryEnv {
            path: Some(bin.into_os_string()),
            ..Default::default()
        };
        assert_found(&discover_codex(&env), &want);
    }

    #[test]
    fn override_wins_and_a_bad_override_is_reported() {
        let t = Temp::new("override");
        let name = if cfg!(windows) { "my.exe" } else { "my" };
        let mine = t.0.join(name);
        write(&mine, b"native program");
        let store = t.0.join(if cfg!(windows) { "store.exe" } else { "store" });
        write(&store, b"native program");
        let mut env = DiscoveryEnv {
            override_path: Some(mine.clone().into_os_string()),
            store_codex: vec![store.clone()],
            ..Default::default()
        };
        assert_found(&discover_codex(&env), &mine);
        assert_found(&discover_antigravity(&env), &mine);
        env.override_path = Some(t.0.join("absent").into_os_string());
        assert!(
            discover_codex(&env)
                .reason
                .unwrap()
                .contains(CODEX_PATH_ENV)
        );
        env.override_path = None;
        assert_found(&discover_codex(&env), &store);
    }
}

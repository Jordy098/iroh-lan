//! Starts the app when the user logs in.
//!
//! Creating network adapters needs admin rights. Windows silently skips or
//! prompts for elevated apps in the usual autostart locations, a scheduled task
//! with highest privileges starts them without a prompt.

/// Passed on automatic starts: stay in the tray instead of opening a window.
pub const AUTOSTART_ARG: &str = "--autostart";

pub fn started_automatically() -> bool {
    std::env::args().any(|a| a == AUTOSTART_ARG)
}

#[cfg(windows)]
mod imp {
    use std::{os::windows::process::CommandExt, path::Path, process::Command};

    use anyhow::{Context, bail};

    const TASK_NAME: &str = "iroh-lan";
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    pub const SUPPORTED: bool = true;

    fn schtasks(args: &[&str]) -> anyhow::Result<std::process::Output> {
        let system_root = std::env::var("SystemRoot").unwrap_or_else(|_| r"C:\Windows".into());
        Command::new(Path::new(&system_root).join(r"System32\schtasks.exe"))
            .args(args)
            .creation_flags(CREATE_NO_WINDOW)
            .output()
            .context("failed to run schtasks")
    }

    pub fn is_enabled() -> anyhow::Result<bool> {
        Ok(schtasks(&["/query", "/tn", TASK_NAME])?.status.success())
    }

    pub fn enable() -> anyhow::Result<()> {
        let exe = std::env::current_exe()?;
        let user = format!(
            r"{}\{}",
            std::env::var("USERDOMAIN").context("USERDOMAIN not set")?,
            std::env::var("USERNAME").context("USERNAME not set")?
        );
        let xml = task_xml(&exe.to_string_lossy(), &user);

        // schtasks expects utf-16 with a byte order mark
        let bytes: Vec<u8> = std::iter::once(0xfeff)
            .chain(xml.encode_utf16())
            .flat_map(u16::to_le_bytes)
            .collect();
        let file = std::env::temp_dir().join(format!("iroh-lan-task-{}.xml", std::process::id()));
        std::fs::write(&file, bytes)?;
        let output = schtasks(&[
            "/create",
            "/f",
            "/tn",
            TASK_NAME,
            "/xml",
            &file.to_string_lossy(),
        ]);
        let _ = std::fs::remove_file(&file);
        check(output?)
    }

    pub fn disable() -> anyhow::Result<()> {
        if !is_enabled()? {
            return Ok(());
        }
        check(schtasks(&["/delete", "/f", "/tn", TASK_NAME])?)
    }

    fn check(output: std::process::Output) -> anyhow::Result<()> {
        if !output.status.success() {
            bail!("{}", String::from_utf8_lossy(&output.stderr).trim());
        }
        Ok(())
    }

    fn escape(s: &str) -> String {
        s.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    }

    // The command line switches of schtasks can't express this: by default
    // tasks don't start on battery and are killed after three days.
    pub(super) fn task_xml(exe: &str, user: &str) -> String {
        let (exe, user, arg) = (escape(exe), escape(user), super::AUTOSTART_ARG);
        format!(
            r#"<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>Reconnects the saved iroh-lan networks after logging in.</Description>
  </RegistrationInfo>
  <Triggers>
    <LogonTrigger>
      <Enabled>true</Enabled>
      <UserId>{user}</UserId>
    </LogonTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <UserId>{user}</UserId>
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>HighestAvailable</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <Priority>5</Priority>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>{exe}</Command>
      <Arguments>{arg}</Arguments>
    </Exec>
  </Actions>
</Task>
"#
        )
    }
}

#[cfg(not(windows))]
mod imp {
    pub const SUPPORTED: bool = false;

    pub fn is_enabled() -> anyhow::Result<bool> {
        Ok(false)
    }
    pub fn enable() -> anyhow::Result<()> {
        anyhow::bail!("autostart is only available on windows")
    }
    pub fn disable() -> anyhow::Result<()> {
        Ok(())
    }
}

pub use imp::{SUPPORTED, disable, enable, is_enabled};

#[cfg(all(test, windows))]
mod tests {
    /// Lets the task scheduler parse the definition without registering it.
    #[test]
    fn task_definition_is_valid() {
        let xml = super::imp::task_xml(r"C:\Tom & Jerry's <x>\iroh-lan.exe", r"PC\José");
        let script = "$s = New-Object -ComObject Schedule.Service; $s.Connect(); \
             $t = $s.NewTask(0); $t.XmlText = $env:TASK_XML; \
             \"$($t.Actions.Item(1).Path)|$($t.Actions.Item(1).Arguments)|\
             $($t.Settings.ExecutionTimeLimit)|$($t.Settings.DisallowStartIfOnBatteries)|\
             $($t.Principal.RunLevel)\"";
        let output = std::process::Command::new("powershell")
            .args(["-NoProfile", "-NonInteractive", "-Command", script])
            .env("TASK_XML", xml)
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            r"C:\Tom & Jerry's <x>\iroh-lan.exe|--autostart|PT0S|False|1",
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

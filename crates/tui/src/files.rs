use core::cmp::Reverse;
use std::env;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use crossterm::event::KeyCode as Key;

const DIRECTORY_LIMIT: usize = 10_000;

pub(crate) struct Entry {
    pub name: OsString,
    pub directory: bool,
    pub size: u64,
}

#[derive(Default)]
pub(crate) struct Browser {
    pub cwd: PathBuf,
    pub entries: Vec<Entry>,
    pub selected: usize,
    pub hidden: bool,
    pub truncated: bool,
}

pub(crate) fn expand(text: &str) -> PathBuf {
    let path = Path::new(text);
    if let Ok(relative) = path.strip_prefix("~")
        && let Some(home) = env::home_dir()
    {
        return home.join(relative);
    }
    path.to_owned()
}

fn directory_for(path: &Path) -> io::Result<PathBuf> {
    let folder = if path.is_dir() {
        path
    } else {
        path.parent().unwrap_or(path)
    };
    if folder.as_os_str().is_empty() {
        env::current_dir()
    } else {
        folder.canonicalize()
    }
}

fn image(path: &Path) -> bool {
    path.extension().is_some_and(|ext| {
        ["png", "jpg", "jpeg"]
            .iter()
            .any(|suffix| ext.eq_ignore_ascii_case(suffix))
    })
}

fn listing(child: &fs::DirEntry) -> Option<Entry> {
    let path = child.path();
    let meta = fs::metadata(&path).ok()?;
    (meta.is_dir() || (meta.is_file() && image(&path))).then(|| Entry {
        name: child.file_name(),
        directory: meta.is_dir(),
        size: meta.len(),
    })
}

fn sort(files: &mut Vec<Entry>, cwd: &Path) {
    files.sort_unstable_by(|left, right| {
        (Reverse(left.directory), &left.name).cmp(&(Reverse(right.directory), &right.name))
    });
    if cwd.parent().is_some() {
        files.insert(
            0,
            Entry {
                name: "..".into(),
                directory: true,
                size: 0,
            },
        );
    }
}

type Listing = (Vec<Entry>, bool);

impl Browser {
    fn scan(&self, cwd: &Path) -> io::Result<Listing> {
        let mut files = Vec::new();
        let mut children = fs::read_dir(cwd)?;
        for child in children.by_ref().take(DIRECTORY_LIMIT) {
            let record = child?;
            if !self.hidden && record.file_name().as_encoded_bytes().starts_with(b".") {
                continue;
            }
            if let Some(file) = listing(&record) {
                files.push(file);
            }
        }
        sort(&mut files, cwd);
        Ok((files, children.next().is_some()))
    }

    pub(crate) fn open(&mut self, path: &Path) -> io::Result<()> {
        let cwd = directory_for(path)?;
        let (files, truncated) = self.scan(&cwd)?;
        let preferred = if self.cwd.parent() == Some(&cwd) {
            self.cwd.file_name()
        } else {
            path.file_name()
        };
        self.selected = files
            .iter()
            .position(|file| Some(file.name.as_os_str()) == preferred)
            .or_else(|| files.iter().position(|file| !file.directory))
            .unwrap_or_default();
        self.cwd = cwd;
        self.entries = files;
        self.truncated = truncated;
        Ok(())
    }

    fn select(&mut self) -> io::Result<Option<PathBuf>> {
        let Some(file) = self.entries.get(self.selected) else {
            return Ok(None);
        };
        let path = self.cwd.join(&file.name);
        if !file.directory {
            return Ok(Some(path));
        }
        self.open(&path)?;
        Ok(None)
    }

    pub(crate) fn key(&mut self, code: Key) -> io::Result<Option<PathBuf>> {
        let last = self.entries.len().saturating_sub(1);
        match (code, self.selected) {
            (Key::Home, _) => self.selected = 0,
            (Key::End, _) => self.selected = last,
            (Key::Up | Key::Char('k'), pos) => self.selected = pos.saturating_sub(1),
            (Key::Down | Key::Char('j'), pos) => self.selected = pos.saturating_add(1).min(last),
            (Key::PageUp, pos) => self.selected = pos.saturating_sub(10),
            (Key::PageDown, pos) => self.selected = pos.saturating_add(10).min(last),
            (Key::Backspace | Key::Left | Key::Char('h'), _) => self.open(&self.cwd.join(".."))?,
            (Key::Char('.' | 'r'), _) => {
                self.hidden ^= code == Key::Char('.');
                self.open(&self.cwd.clone())?;
            }
            (Key::Right | Key::Enter | Key::Char('l'), _) => return self.select(),
            _ => {}
        }
        Ok(None)
    }
}

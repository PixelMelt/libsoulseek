use std::ops::Range;
use std::sync::Arc;

use crate::types::FileAttributes;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CatalogError {
    #[error(
        "virtual folder path {0:?} is invalid: its backslash-separated components must be \
         non-empty and contain no slash"
    )]
    InvalidFolder(String),
    #[error(
        "file name {name:?} in {folder:?} is invalid: names must be non-empty and contain \
         no slash or backslash"
    )]
    InvalidFileName { folder: String, name: String },
    #[error("file name {name:?} appears twice in {folder:?}")]
    DuplicateFile { folder: String, name: String },
    #[error("virtual folder path {0:?} appears twice")]
    DuplicateFolder(String),
}

#[derive(Debug, Clone, Default)]
pub struct ShareCatalog {
    folders: Vec<CatalogFolder>,
    file_count: u32,
}

#[derive(Debug, Clone)]
pub struct CatalogFolder {
    first_file: u32,
    entry: Arc<FolderEntry>,
}

#[derive(Debug, Clone, PartialEq)]
struct FolderEntry {
    virtual_path: Box<str>,
    virtual_path_lower: Box<str>,
    key: Box<[u8]>,
    files: Box<[CatalogFile]>,
    buddy_only: bool,
}

#[derive(Debug, Clone, Default)]
pub struct PreviousCatalog {
    catalog: Arc<ShareCatalog>,
    folders_by_path: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CatalogFile {
    name: Box<str>,
    distinct_key: Option<Box<[u8]>>,
    size: u64,
    modified: u64,
    attributes: FileAttributes,
}

fn valid_folder(virtual_path: &str) -> bool {
    virtual_path
        .split('\\')
        .all(|component| !component.is_empty() && !component.contains('/'))
}

fn valid_name(name: &str) -> bool {
    !name.is_empty() && !name.contains(['/', '\\'])
}

impl ShareCatalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_folder(
        &mut self,
        virtual_path: String,
        key: Vec<u8>,
        buddy_only: bool,
        mut files: Vec<CatalogFile>,
    ) -> Result<(), CatalogError> {
        if !valid_folder(&virtual_path) {
            return Err(CatalogError::InvalidFolder(virtual_path));
        }
        if let Some(file) = files.iter().find(|file| !valid_name(&file.name)) {
            return Err(CatalogError::InvalidFileName {
                folder: virtual_path,
                name: file.name.to_string(),
            });
        }
        files.sort_by(|left, right| left.name.cmp(&right.name));
        if let Some(pair) = files.windows(2).find(|pair| pair[0].name == pair[1].name) {
            return Err(CatalogError::DuplicateFile {
                folder: virtual_path,
                name: pair[0].name.to_string(),
            });
        }
        let first_file = self.file_count;
        self.file_count += files.len() as u32;
        self.folders.push(CatalogFolder {
            first_file,
            entry: Arc::new(FolderEntry {
                virtual_path_lower: virtual_path.to_lowercase().into_boxed_str(),
                virtual_path: virtual_path.into_boxed_str(),
                key: key.into_boxed_slice(),
                files: files.into_boxed_slice(),
                buddy_only,
            }),
        });
        Ok(())
    }

    pub fn push_folder_reusing(
        &mut self,
        previous: &PreviousCatalog,
        virtual_path: String,
        key: Vec<u8>,
        buddy_only: bool,
        files: Vec<CatalogFile>,
    ) -> Result<(), CatalogError> {
        self.push_folder(virtual_path, key, buddy_only, files)?;
        let pushed = self.folders.last_mut().expect("a folder was just pushed");
        if let Some(entry) = previous.entry(pushed.virtual_path())
            && *entry == pushed.entry
        {
            pushed.entry = entry.clone();
        }
        Ok(())
    }

    pub fn folders(&self) -> &[CatalogFolder] {
        &self.folders
    }

    pub fn files<'a>(&self, folder: &'a CatalogFolder) -> &'a [CatalogFile] {
        folder.files()
    }

    pub fn file_count(&self) -> usize {
        self.file_count as usize
    }

    pub(crate) fn folder_for_file(&self, file: u32) -> u32 {
        self.folders
            .partition_point(|folder| folder.file_range().end <= file) as u32
    }

    pub(crate) fn set_attributes(&mut self, file: u32, attributes: FileAttributes) {
        let folder = self.folder_for_file(file) as usize;
        let folder = &mut self.folders[folder];
        let entry = Arc::make_mut(&mut folder.entry);
        entry.files[(file - folder.first_file) as usize].attributes = attributes;
    }
}

impl PreviousCatalog {
    pub fn new(catalog: Arc<ShareCatalog>) -> Self {
        let mut folders_by_path: Vec<u32> = (0..catalog.folders.len() as u32).collect();
        folders_by_path.sort_unstable_by(|&left, &right| {
            catalog.folders[left as usize]
                .virtual_path()
                .cmp(catalog.folders[right as usize].virtual_path())
        });
        Self {
            catalog,
            folders_by_path,
        }
    }

    fn entry(&self, virtual_path: &str) -> Option<&Arc<FolderEntry>> {
        let folders = &self.catalog.folders;
        let position = self
            .folders_by_path
            .binary_search_by(|&folder| folders[folder as usize].virtual_path().cmp(virtual_path))
            .ok()?;
        Some(&folders[self.folders_by_path[position] as usize].entry)
    }
}

impl CatalogFolder {
    pub fn virtual_path(&self) -> &str {
        &self.entry.virtual_path
    }

    pub fn key(&self) -> &[u8] {
        &self.entry.key
    }

    pub fn buddy_only(&self) -> bool {
        self.entry.buddy_only
    }

    pub(crate) fn virtual_path_lower(&self) -> &str {
        &self.entry.virtual_path_lower
    }

    pub(crate) fn files(&self) -> &[CatalogFile] {
        &self.entry.files
    }

    pub(crate) fn file_range(&self) -> Range<u32> {
        self.first_file..self.first_file + self.entry.files.len() as u32
    }

    pub(crate) fn file(&self, id: u32) -> &CatalogFile {
        &self.entry.files[(id - self.first_file) as usize]
    }
}

impl CatalogFile {
    pub fn new(
        name: String,
        key: Vec<u8>,
        size: u64,
        modified: u64,
        attributes: FileAttributes,
    ) -> Self {
        Self {
            distinct_key: (key != name.as_bytes()).then(|| key.into_boxed_slice()),
            name: name.into_boxed_str(),
            size,
            modified,
            attributes,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn key(&self) -> &[u8] {
        self.distinct_key.as_deref().unwrap_or(self.name.as_bytes())
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn modified(&self) -> u64 {
        self.modified
    }

    pub fn attributes(&self) -> &FileAttributes {
        &self.attributes
    }

    pub(crate) fn name_lower(&self) -> String {
        self.name.to_lowercase()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(name: &str) -> CatalogFile {
        CatalogFile::new(
            name.into(),
            name.as_bytes().to_vec(),
            1,
            0,
            FileAttributes::default(),
        )
    }

    #[test]
    fn folders_and_names_follow_the_virtual_path_rules() {
        let mut catalog = ShareCatalog::new();
        for path in ["", "Music\\", "\\Music", "Mu/sic", "Music\\\\Album"] {
            assert_eq!(
                catalog.push_folder(path.into(), Vec::new(), false, Vec::new()),
                Err(CatalogError::InvalidFolder(path.into()))
            );
        }
        for name in ["", "a/b", "a\\b"] {
            assert!(matches!(
                catalog.push_folder("Music".into(), Vec::new(), false, vec![file(name)]),
                Err(CatalogError::InvalidFileName { .. })
            ));
        }
        assert!(matches!(
            catalog.push_folder(
                "Music".into(),
                Vec::new(),
                false,
                vec![file("b.mp3"), file("a.mp3"), file("b.mp3")]
            ),
            Err(CatalogError::DuplicateFile { .. })
        ));
        assert!(catalog.folders().is_empty());
        catalog
            .push_folder(
                "Music\\Album".into(),
                b"/music/album".to_vec(),
                true,
                vec![file("b.mp3"), file("a.mp3")],
            )
            .unwrap();
        let folder = &catalog.folders()[0];
        let names: Vec<&str> = catalog
            .files(folder)
            .iter()
            .map(CatalogFile::name)
            .collect();
        assert_eq!(names, ["a.mp3", "b.mp3"]);
        assert!(folder.buddy_only());
    }

    fn music(folders: &[(&str, bool, &[&str])]) -> ShareCatalog {
        rebuilt(&PreviousCatalog::default(), folders)
    }

    fn rebuilt(previous: &PreviousCatalog, folders: &[(&str, bool, &[&str])]) -> ShareCatalog {
        let mut catalog = ShareCatalog::new();
        for (path, buddy_only, names) in folders {
            catalog
                .push_folder_reusing(
                    previous,
                    (*path).into(),
                    path.as_bytes().to_vec(),
                    *buddy_only,
                    names.iter().map(|name| file(name)).collect(),
                )
                .unwrap();
        }
        catalog
    }

    #[test]
    fn a_rebuilt_catalog_shares_only_the_folders_that_stayed_the_same() {
        let old = Arc::new(music(&[
            ("Music\\B", false, &["1.mp3", "2.mp3"]),
            ("Music\\A", false, &["1.mp3"]),
            ("Music\\C", false, &["1.mp3"]),
            ("Music", false, &[]),
        ]));
        let new = rebuilt(
            &PreviousCatalog::new(old.clone()),
            &[
                ("Music", false, &[]),
                ("Music\\A", false, &["1.mp3", "new.mp3"]),
                ("Music\\B", false, &["2.mp3", "1.mp3"]),
                ("Music\\C", true, &["1.mp3"]),
                ("Music\\D", false, &["1.mp3"]),
            ],
        );
        let shared: Vec<&str> = new
            .folders()
            .iter()
            .filter(|folder| {
                old.folders()
                    .iter()
                    .any(|other| Arc::ptr_eq(&folder.entry, &other.entry))
            })
            .map(CatalogFolder::virtual_path)
            .collect();
        assert_eq!(shared, ["Music", "Music\\B"]);
        assert_eq!(new.file_count(), 6);
        let owners: Vec<u32> = (0..6).map(|file| new.folder_for_file(file)).collect();
        assert_eq!(owners, [1, 1, 2, 2, 3, 4]);
        assert!(new.folders()[3].buddy_only());
    }

    #[test]
    fn attributes_set_on_a_shared_folder_leave_the_previous_catalog_alone() {
        let old = Arc::new(music(&[("Music", false, &["1.mp3", "2.mp3"])]));
        let mut new = rebuilt(
            &PreviousCatalog::new(old.clone()),
            &[("Music", false, &["1.mp3", "2.mp3"])],
        );
        let attributes = FileAttributes {
            bitrate: Some(320),
            ..Default::default()
        };
        new.set_attributes(1, attributes.clone());
        assert_eq!(*new.folders()[0].files()[1].attributes(), attributes);
        assert_eq!(
            *old.folders()[0].files()[1].attributes(),
            FileAttributes::default()
        );
    }

    #[test]
    fn a_key_that_differs_from_the_name_is_kept() {
        let same = file("a.mp3");
        assert_eq!(same.key(), b"a.mp3");
        let distinct = CatalogFile::new(
            "a\u{fffd}.mp3".into(),
            b"a\xff.mp3".to_vec(),
            1,
            0,
            FileAttributes::default(),
        );
        assert_eq!(distinct.key(), b"a\xff.mp3");
    }
}

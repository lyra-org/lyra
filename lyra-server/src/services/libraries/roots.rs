// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::path::{
    Component,
    Path,
    PathBuf,
};

use anyhow::{
    Context,
    bail,
};
use lyra_db::{
    entries::classify_file_kind,
    libraries::lexical_normalize_path,
};

use crate::services::{
    auth::Principal,
    catalog::Viewer,
    covers::is_cover_file,
};

/// Where `root` leads now. A root can be retargeted while a batch of files is being judged, so no
/// answer outlives one decision.
fn canonical_root(root: &Path) -> Option<PathBuf> {
    #[cfg(test)]
    tests::ROOT_READS.with(|reads| reads.set(reads.get() + 1));
    std::fs::canonicalize(root).ok()
}

struct LibraryRoot {
    db_id: Option<agdb::DbId>,
    path: PathBuf,
    /// The root's path normalized without touching the disk, since a root may itself be a link.
    lexical: PathBuf,
    visible: bool,
    follows_links: bool,
}

impl LibraryRoot {
    /// Whether `lexical`, a path under this root, is `target` by name: no link lies between them
    /// but the root itself.
    fn names(&self, lexical: &Path, target: &Path) -> bool {
        lexical == target
            || lexical.strip_prefix(&self.lexical).is_ok_and(|rest| {
                canonical_root(&self.path).is_some_and(|root| root.join(rest) == target)
            })
    }
}

/// Where a viewer may be served files from: read from one snapshot, then checked against
/// the disk once per file. A link can be retargeted after a scan, so the server checks a file each
/// time it serves or registers it.
pub(crate) struct MediaRoots {
    libraries: Vec<LibraryRoot>,
    covers: Option<PathBuf>,
    /// What a followed link may lead to outside every library, by the target's real name.
    outside_rule: fn(&Path) -> bool,
    /// Whether a file a library holds must be held by the library its path is named in.
    confined: bool,
}

impl MediaRoots {
    /// The roots of every library, those `viewer` can't see among them only to refuse.
    pub(crate) fn libraries(db: &impl lyra_db::DbAccess, viewer: &Viewer) -> anyhow::Result<Self> {
        let visible = viewer.visible_libraries(db)?;
        let libraries = lyra_db::libraries::get(db)?
            .into_iter()
            .map(|library| LibraryRoot {
                db_id: library.db_id,
                lexical: lexical_normalize_path(&library.path),
                visible: visible
                    .as_ref()
                    .is_none_or(|ids| library.db_id.is_some_and(|id| ids.contains(&id))),
                follows_links: library.follows_links(),
                path: library.path,
            })
            .collect();
        Ok(Self {
            libraries,
            covers: None,
            outside_rule: is_media_file,
            confined: false,
        })
    }

    /// [`Self::libraries`] as `principal` sees them, or as the system does without one.
    pub(crate) fn for_principal(
        db: &impl lyra_db::DbAccess,
        principal: Option<&Principal>,
    ) -> anyhow::Result<Self> {
        Self::libraries(db, &Viewer::of(db, principal.cloned())?)
    }

    /// Also allows the files the server wrote under `covers`, whose links lead nowhere else.
    pub(crate) fn and_covers(mut self, covers: PathBuf) -> Self {
        self.covers = Some(covers);
        self
    }

    /// Narrows what a followed link may lead to outside every library to cover images, and a file
    /// a library holds to one of the library its path is named in, for files served as covers.
    pub(crate) fn for_covers(mut self) -> Self {
        self.outside_rule = is_cover_file;
        self.confined = true;
        self
    }

    /// The file to open for `path`, if these roots allow it, for a caller that has others to try
    /// or takes a refusal as nothing being there. Blocks on the disk.
    pub(crate) fn admits_file(&self, path: &Path) -> Option<PathBuf> {
        let target = regular_target(path).ok()?;
        self.admits(path, &target).then_some(target)
    }

    /// The file to open for `path`, or why it may not be served, logging a refusal. Blocks on the
    /// disk.
    pub(crate) fn resolve(&self, path: &Path) -> anyhow::Result<PathBuf> {
        let target = regular_target(path).inspect_err(|err| {
            tracing::debug!(path = %path.display(), error = %format!("{err:#}"), "file not resolved");
        })?;
        if self.admits(path, &target) {
            return Ok(target);
        }
        tracing::warn!(
            path = %path.display(),
            target = %target.display(),
            "refused a file outside the roots it may come from"
        );
        bail!("the file is outside library and cover roots");
    }

    /// [`Self::resolve`] off the async threads.
    pub(crate) async fn resolve_off_thread(self, path: PathBuf) -> anyhow::Result<PathBuf> {
        tokio::task::spawn_blocking(move || self.resolve(&path))
            .await
            .context("path resolution task panicked")?
    }

    /// The place of the library `db_id` among the roots, as [`RealRoots::holder`] gives it.
    pub(crate) fn position(&self, db_id: agdb::DbId) -> Option<usize> {
        self.libraries
            .iter()
            .position(|library| library.db_id == Some(db_id))
    }

    /// Where every library's root leads now.
    pub(crate) fn real_roots(&self) -> RealRoots {
        RealRoots(
            self.libraries
                .iter()
                .map(|library| canonical_root(&library.path))
                .collect(),
        )
    }

    /// The deepest library holding `lexical` by name, of libraries at one root the earliest
    /// created. Its setting decides whether a link there is followed.
    fn owner(&self, lexical: &Path) -> Option<&LibraryRoot> {
        self.owner_place(lexical)
            .map(|place| &self.libraries[place])
    }

    /// [`Self::owner`]'s place among the roots.
    fn owner_place(&self, lexical: &Path) -> Option<usize> {
        let mut owner: Option<(usize, usize)> = None;
        for (place, library) in self.libraries.iter().enumerate() {
            let depth = library.lexical.components().count();
            if lexical.starts_with(&library.lexical)
                && owner.is_none_or(|(_, deepest)| depth > deepest)
            {
                owner = Some((place, depth));
            }
        }
        owner.map(|(place, _)| place)
    }

    /// The library speaking for `lexical`, if the viewer sees it.
    fn visible_owner(&self, lexical: &Path) -> Option<&LibraryRoot> {
        self.owner(lexical).filter(|owner| owner.visible)
    }

    fn sees_every_library(&self) -> bool {
        self.libraries.iter().all(|library| library.visible)
    }

    /// Whether the viewer may be served `target` through `path`: the library holding `target` is
    /// one it sees, or none does and the library speaking for `path` follows links to it.
    fn admits(&self, path: &Path, target: &Path) -> bool {
        let lexical = lexical_normalize_path(path);
        let owner = self.visible_owner(&lexical);
        // `..` can climb out of a link and land back on the file's own name.
        let climbs = path
            .components()
            .any(|component| component == Component::ParentDir);
        // Whichever library holds an ordinary file of one, a viewer seeing them all sees it, with
        // no root to read but a linked one of its own.
        if !climbs
            && self.sees_every_library()
            && owner.is_some_and(|owner| owner.names(&lexical, target))
        {
            return true;
        }
        let covers = self.covers.as_deref().and_then(canonical_root);
        if covers.is_some_and(|covers| target.starts_with(covers)) {
            return true;
        }
        let real = self.real_roots();
        match real.holder(target) {
            Some(holder) => {
                self.libraries[holder].visible
                    && (!self.confined || self.owner_place(&lexical) == Some(holder))
            }
            None => {
                owner.is_some_and(|owner| owner.follows_links)
                    && (self.outside_rule)(target)
                    // `..` after a link leaves the link's target, which normalizing can't tell.
                    && std::fs::canonicalize(&lexical).is_ok_and(|named| named == target)
            }
        }
    }
}

/// Where each library's root led at one moment, in the order the libraries were created. A root
/// that led nowhere holds nothing.
pub(crate) struct RealRoots(Vec<Option<PathBuf>>);

impl RealRoots {
    pub(crate) fn paths(&self) -> impl Iterator<Item = &Path> {
        self.0.iter().flatten().map(PathBuf::as_path)
    }

    /// The library holding `target`, a real path, by its place in the order: the one whose root
    /// holds it most deeply, and of libraries at one root the earliest created.
    pub(crate) fn holder(&self, target: &Path) -> Option<usize> {
        let mut holder: Option<(usize, usize)> = None;
        for (index, root) in self.0.iter().enumerate() {
            let Some(root) = root.as_deref().filter(|root| target.starts_with(root)) else {
                continue;
            };
            let depth = root.components().count();
            if holder.is_none_or(|(_, deepest)| depth > deepest) {
                holder = Some((index, depth));
            }
        }
        holder.map(|(index, _)| index)
    }
}

#[cfg(test)]
impl MediaRoots {
    /// Visible libraries at `roots`, for tests of what reads through them without a database.
    pub(crate) fn around(roots: impl IntoIterator<Item = PathBuf>) -> Self {
        Self {
            libraries: roots
                .into_iter()
                .map(|path| LibraryRoot {
                    db_id: None,
                    lexical: lexical_normalize_path(&path),
                    visible: true,
                    follows_links: false,
                    path,
                })
                .collect(),
            covers: None,
            outside_rule: is_media_file,
            confined: false,
        }
    }

    /// The place of the library at `root` among the roots.
    pub(crate) fn position_at(&self, root: &Path) -> Option<usize> {
        self.libraries
            .iter()
            .position(|library| library.path == root)
    }

    /// Has the library at `root` follow links.
    pub(crate) fn following(mut self, root: &Path) -> Self {
        for library in &mut self.libraries {
            library.follows_links |= library.path == root;
        }
        self
    }
}

/// The regular file `path` leads to.
fn regular_target(path: &Path) -> anyhow::Result<PathBuf> {
    let target = std::fs::canonicalize(path).context("failed to resolve the file's path")?;
    let metadata = std::fs::metadata(&target).context("failed to read the file's metadata")?;
    if !metadata.is_file() {
        bail!("the path is not a regular file");
    }
    Ok(target)
}

/// Whether the file's name is one a followed link may lead to: audio, a cue sheet or a cover.
pub(crate) fn is_media_file(path: &Path) -> bool {
    classify_file_kind(path).is_some() || is_cover_file(path)
}

#[cfg(test)]
mod tests {
    use lyra_db::DbAccessMut;
    use std::{
        collections::HashSet,
        fs,
        os::unix::fs::symlink,
        process::Command,
    };

    use agdb::DbAny;
    use tempfile::TempDir;

    use super::*;

    thread_local! {
        /// How many times this thread resolved a root.
        pub(super) static ROOT_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// A library that follows links or doesn't, a second one, and a folder outside both.
    struct Layout {
        db: DbAny,
        _dir: TempDir,
        library: PathBuf,
        library_id: String,
        listener: (agdb::DbId, String),
        other: PathBuf,
        outside: PathBuf,
    }

    fn insert_library(db: &mut impl DbAccessMut, name: &str, path: &Path, follow: bool) -> String {
        let mut library = lyra_db::test_db::insert_test_library_node(db, name, path.to_path_buf())
            .expect("library inserted");
        library.follow_links = follow.then_some(true);
        let id = library.db_id.expect("inserted library has an id");
        db.exec_mut(
            agdb::QueryBuilder::insert()
                .edges()
                .from("libraries")
                .to(id)
                .query(),
        )
        .expect("library connected");
        lyra_db::libraries::update(db, &library).expect("library connected");
        library.id
    }

    fn layout(follow: bool) -> anyhow::Result<Layout> {
        let dir = tempfile::tempdir()?;
        let root = fs::canonicalize(dir.path())?;
        let (library, other, outside) = (
            root.join("library"),
            root.join("other"),
            root.join("outside"),
        );
        for path in [&library, &other, &outside] {
            fs::create_dir_all(path)?;
        }
        fs::write(outside.join("config.json"), "secret")?;
        fs::write(outside.join("song.flac"), "audio")?;
        fs::write(outside.join("cover.JPG"), "image")?;
        let mut db = lyra_db::test_db::new_test_db()?;
        let library_id = insert_library(&mut db, "Library", &library, follow);
        insert_library(&mut db, "Other", &other, false);
        let user = lyra_db::fixtures::test_user("listener")?;
        let listener = (lyra_db::users::create(&mut db, &user)?, user.id);
        Ok(Layout {
            db,
            listener,
            _dir: dir,
            library,
            library_id,
            other,
            outside,
        })
    }

    impl Layout {
        fn system(&self) -> MediaRoots {
            MediaRoots::for_principal(&self.db, None).expect("roots read")
        }

        /// As a user who sees only the first library.
        fn listener(&self) -> MediaRoots {
            let principal = Principal::from_parts(
                self.listener.0,
                self.listener.1.clone(),
                "listener".to_string(),
                Vec::new(),
                None,
                HashSet::from([self.library_id.clone()]),
            );
            MediaRoots::for_principal(&self.db, Some(&principal)).expect("roots read")
        }
    }

    fn refused(roots: &MediaRoots, path: &Path) -> bool {
        roots
            .resolve(path)
            .is_err_and(|err| err.to_string().contains("outside library"))
    }

    #[test]
    fn a_refused_or_missing_file_fails_without_its_path() -> anyhow::Result<()> {
        let layout = layout(false)?;
        let outside = layout.outside.join("Private Artist.flac");
        fs::write(&outside, "audio")?;
        let directory = layout.library.join("Private Album.flac");
        fs::create_dir_all(&directory)?;
        let roots = layout.system();
        for path in [
            outside,
            directory,
            layout.library.join("Private Missing.flac"),
        ] {
            let err = roots.resolve(&path).expect_err("not served");
            assert!(!format!("{err:#}").contains("Private"), "{err:#}");
        }
        Ok(())
    }

    #[test]
    fn a_file_in_a_library_resolves_with_links_inside_it() -> anyhow::Result<()> {
        let layout = layout(false)?;
        let song = layout.library.join("song.flac");
        fs::write(&song, "audio")?;
        let link = layout.library.join("link.flac");
        symlink(&song, &link)?;

        assert_eq!(layout.system().resolve(&song)?, song);
        assert_eq!(layout.system().resolve(&link)?, song);
        Ok(())
    }

    #[test]
    fn a_link_out_of_a_library_needs_the_setting_and_a_media_target() -> anyhow::Result<()> {
        for name in ["song.flac", "cover.JPG"] {
            let off = layout(false)?;
            let link = off.library.join("link.flac");
            symlink(off.outside.join(name), &link)?;
            assert!(refused(&off.system(), &link));

            let on = layout(true)?;
            let link = on.library.join("link.flac");
            symlink(on.outside.join(name), &link)?;
            assert_eq!(on.system().resolve(&link)?, on.outside.join(name));
        }

        let on = layout(true)?;
        let link = on.library.join("x.flac");
        symlink(on.outside.join("config.json"), &link)?;
        assert!(refused(&on.system(), &link));
        Ok(())
    }

    #[test]
    fn a_retargeted_link_is_judged_by_its_new_target() -> anyhow::Result<()> {
        for follow in [false, true] {
            let layout = layout(follow)?;
            let song = layout.library.join("song.flac");
            fs::write(&song, "audio")?;
            assert!(layout.system().resolve(&song).is_ok());

            fs::remove_file(&song)?;
            symlink(layout.outside.join("config.json"), &song)?;
            assert!(refused(&layout.system(), &song), "follow_links {follow}");
        }
        Ok(())
    }

    #[test]
    fn a_followed_folder_serves_only_media_by_its_real_name() -> anyhow::Result<()> {
        let layout = layout(true)?;
        let folder = layout.library.join("linked");
        symlink(&layout.outside, &folder)?;

        assert_eq!(
            layout.system().resolve(&folder.join("song.flac"))?,
            layout.outside.join("song.flac")
        );
        assert!(refused(&layout.system(), &folder.join("config.json")));
        Ok(())
    }

    #[test]
    fn a_link_into_a_library_the_viewer_cant_see_is_refused() -> anyhow::Result<()> {
        for follow in [false, true] {
            let layout = layout(follow)?;
            let target = layout.other.join("song.flac");
            fs::write(&target, "audio")?;
            let link = layout.library.join("link.flac");
            symlink(&target, &link)?;

            assert!(refused(&layout.listener(), &link), "follow_links {follow}");
            assert!(refused(&layout.listener(), &target));
            assert_eq!(layout.system().resolve(&link)?, target);
        }
        Ok(())
    }

    #[test]
    fn a_library_the_viewer_cant_see_lends_no_following() -> anyhow::Result<()> {
        let mut layout = layout(false)?;
        let hidden = layout.other.join("nested");
        fs::create_dir_all(&hidden)?;
        insert_library(&mut layout.db, "Hidden", &hidden, true);
        let link = hidden.join("link.flac");
        symlink(layout.outside.join("song.flac"), &link)?;

        assert!(refused(&layout.listener(), &link));
        Ok(())
    }

    #[test]
    fn a_hidden_library_nested_in_a_visible_one_keeps_its_files() -> anyhow::Result<()> {
        let mut layout = layout(false)?;
        let hidden = layout.library.join("private");
        fs::create_dir_all(&hidden)?;
        insert_library(&mut layout.db, "Private", &hidden, false);
        let secret = hidden.join("song.flac");
        fs::write(&secret, "audio")?;
        let link = layout.library.join("link.flac");
        symlink(&secret, &link)?;
        let folder = layout.library.join("folder");
        symlink(&hidden, &folder)?;

        let roots = layout.listener();
        assert!(refused(&roots, &link));
        assert!(refused(&roots, &folder.join("song.flac")));
        assert!(
            refused(&roots, &secret),
            "the nested library holds the file"
        );
        assert_eq!(layout.system().resolve(&secret)?, secret);
        Ok(())
    }

    #[test]
    fn a_visible_library_nested_in_a_hidden_one_keeps_its_own_links() -> anyhow::Result<()> {
        let mut layout = layout(false)?;
        let nested = layout.other.join("shared");
        fs::create_dir_all(&nested)?;
        let shared = insert_library(&mut layout.db, "Shared", &nested, false);
        layout.library_id = shared;
        let song = nested.join("song.flac");
        fs::write(&song, "audio")?;
        let inside = nested.join("inside.flac");
        symlink(&song, &inside)?;
        let secret = layout.other.join("secret.flac");
        fs::write(&secret, "audio")?;
        let escape = nested.join("escape.flac");
        symlink(&secret, &escape)?;

        let roots = layout.listener();
        assert_eq!(roots.resolve(&song)?, song);
        assert_eq!(roots.resolve(&inside)?, song);
        assert!(refused(&roots, &escape));
        assert!(refused(&roots, &secret));
        Ok(())
    }

    #[test]
    fn a_nested_library_follows_links_by_its_own_setting() -> anyhow::Result<()> {
        for (parent, nested) in [(true, false), (false, true)] {
            let mut layout = layout(parent)?;
            let inner = layout.library.join("nested");
            fs::create_dir_all(&inner)?;
            insert_library(&mut layout.db, "Nested", &inner, nested);
            let target = layout.outside.join("song.flac");
            let in_parent = layout.library.join("link.flac");
            let in_nested = inner.join("link.flac");
            symlink(&target, &in_parent)?;
            symlink(&target, &in_nested)?;

            let roots = layout.system();
            assert_eq!(roots.resolve(&in_parent).is_ok(), parent);
            assert_eq!(roots.resolve(&in_nested).is_ok(), nested);
        }
        Ok(())
    }

    #[test]
    fn an_ordinary_file_reads_no_root_but_an_aliased_one_of_its_own() -> anyhow::Result<()> {
        let mut layout = layout(false)?;
        insert_library(
            &mut layout.db,
            "Gone",
            &layout.outside.join("unmounted"),
            false,
        );
        let song = layout.library.join("song.flac");
        fs::write(&song, "audio")?;
        let alias = layout.outside.join("alias");
        symlink(&layout.library, &alias)?;
        insert_library(&mut layout.db, "Alias", &alias, false);

        let roots = layout.system();
        let root_reads = |path: &Path| {
            ROOT_READS.set(0);
            roots.resolve(path).map(|_| ROOT_READS.get())
        };
        assert_eq!(root_reads(&song)?, 0);
        assert_eq!(root_reads(&alias.join("song.flac"))?, 1);
        Ok(())
    }

    #[test]
    fn a_cover_outside_every_library_must_be_named_as_one() -> anyhow::Result<()> {
        let layout = layout(true)?;
        let (audio, image) = (
            layout.library.join("cover.jpg"),
            layout.library.join("cover.png"),
        );
        symlink(layout.outside.join("song.flac"), &audio)?;
        symlink(layout.outside.join("cover.JPG"), &image)?;

        let roots = layout.system().for_covers();
        assert!(refused(&roots, &audio));
        assert_eq!(roots.resolve(&image)?, layout.outside.join("cover.JPG"));
        assert!(
            layout.system().resolve(&audio).is_ok(),
            "plugin files keep the media rule"
        );
        Ok(())
    }

    #[test]
    fn a_cover_is_one_of_the_library_holding_its_folder() -> anyhow::Result<()> {
        let layout = layout(false)?;
        let image = layout.other.join("cover.png");
        fs::write(&image, "image")?;
        let link = layout.library.join("cover.jpg");
        symlink(&image, &link)?;

        assert!(refused(&layout.system().for_covers(), &link));
        assert_eq!(
            layout.system().for_covers().resolve(&image)?,
            image,
            "named in its own library"
        );
        assert_eq!(layout.system().resolve(&link)?, image, "not as a cover");

        let album = layout.other.join("album");
        fs::create_dir_all(&album)?;
        fs::write(album.join("cover.png"), "image")?;
        let folder = layout.library.join("album");
        symlink(&album, &folder)?;
        assert!(
            refused(&layout.system().for_covers(), &folder.join("cover.png")),
            "a folder linked into another library"
        );
        Ok(())
    }

    #[test]
    fn a_retargeted_hidden_root_is_seen_by_the_next_decision() -> anyhow::Result<()> {
        let mut layout = layout(true)?;
        let base = layout.library.parent().expect("library has a parent");
        let (old, secret, alias) = (base.join("old"), base.join("secret"), base.join("hidden"));
        fs::create_dir_all(&old)?;
        fs::create_dir_all(&secret)?;
        symlink(&old, &alias)?;
        insert_library(&mut layout.db, "Hidden", &alias, false);
        fs::write(secret.join("song.flac"), "audio")?;
        let warm = layout.library.join("warm.flac");
        symlink(layout.outside.join("song.flac"), &warm)?;
        let link = layout.library.join("link.flac");
        symlink(secret.join("song.flac"), &link)?;

        let roots = layout.listener();
        roots.resolve(&warm)?;
        assert!(roots.resolve(&link).is_ok(), "outside every library so far");

        fs::remove_file(&alias)?;
        symlink(&secret, &alias)?;
        assert!(refused(&roots, &link));
        Ok(())
    }

    #[test]
    fn a_retargeted_visible_root_is_seen_by_the_next_decision() -> anyhow::Result<()> {
        let mut layout = layout(false)?;
        let base = layout.library.parent().expect("library has a parent");
        let (first, second, alias) = (base.join("first"), base.join("second"), base.join("alias"));
        let hidden = first.join("private");
        fs::create_dir_all(&hidden)?;
        fs::create_dir_all(&second)?;
        symlink(&first, &alias)?;
        fs::write(first.join("song.flac"), "audio")?;
        fs::write(second.join("song.flac"), "audio")?;
        fs::write(hidden.join("secret.flac"), "audio")?;
        symlink(&hidden, second.join("private"))?;
        let shared = insert_library(&mut layout.db, "Alias", &alias, false);
        insert_library(&mut layout.db, "Private", &hidden, false);
        layout.library_id = shared;

        let roots = layout.listener();
        roots.resolve(&alias.join("song.flac"))?;

        fs::remove_file(&alias)?;
        symlink(&second, &alias)?;
        assert!(refused(&roots, &alias.join("private/secret.flac")));
        Ok(())
    }

    #[test]
    fn a_visible_root_retargeted_over_a_hidden_one_doesnt_serve_its_files() -> anyhow::Result<()> {
        let mut layout = layout(false)?;
        let base = layout.library.parent().expect("library has a parent");
        let (old, parent, alias) = (base.join("old"), base.join("parent"), base.join("alias"));
        let hidden = parent.join("private");
        fs::create_dir_all(&old)?;
        fs::create_dir_all(&hidden)?;
        fs::write(parent.join("song.flac"), "audio")?;
        fs::write(hidden.join("secret.flac"), "audio")?;
        symlink(&old, &alias)?;
        layout.library_id = insert_library(&mut layout.db, "Alias", &alias, false);
        insert_library(&mut layout.db, "Private", &hidden, false);

        fs::remove_file(&alias)?;
        symlink(&parent, &alias)?;
        let roots = layout.listener();
        assert_eq!(
            roots.resolve(&alias.join("song.flac"))?,
            parent.join("song.flac")
        );
        assert!(refused(&roots, &alias.join("private/secret.flac")));
        Ok(())
    }

    #[test]
    fn a_hidden_root_turned_into_a_link_keeps_what_it_leads_to() -> anyhow::Result<()> {
        let mut layout = layout(false)?;
        let private = layout.library.join("private");
        fs::create_dir_all(&private)?;
        let secret = private.join("secret.flac");
        fs::write(&secret, "audio")?;
        let song = layout.library.join("song.flac");
        fs::write(&song, "audio")?;
        let hidden = layout.outside.join("hidden");
        fs::create_dir_all(&hidden)?;
        insert_library(&mut layout.db, "Hidden", &hidden, false);

        let roots = layout.listener();
        assert_eq!(roots.resolve(&secret)?, secret);
        fs::remove_dir(&hidden)?;
        symlink(&private, &hidden)?;
        assert_eq!(roots.resolve(&song)?, song);
        assert!(refused(&roots, &secret));
        assert!(refused(&roots, &hidden.join("secret.flac")));
        Ok(())
    }

    #[test]
    fn of_libraries_at_one_root_the_earliest_holds_it_for_every_viewer() -> anyhow::Result<()> {
        for hidden_first in [true, false] {
            let mut layout = layout(false)?;
            let shared = layout.outside.join("shared");
            fs::create_dir_all(&shared)?;
            let song = shared.join("song.flac");
            fs::write(&song, "audio")?;
            let alias = layout.other.join("alias");
            symlink(&shared, &alias)?;
            let (first, second) = if hidden_first {
                (&shared, &alias)
            } else {
                (&alias, &shared)
            };
            let first_id = insert_library(&mut layout.db, "First", first, false);
            let second_id = insert_library(&mut layout.db, "Second", second, false);
            layout.library_id = if hidden_first { second_id } else { first_id };

            let roots = layout.listener();
            for path in [song.clone(), alias.join("song.flac")] {
                assert_eq!(
                    roots.resolve(&path).is_ok(),
                    !hidden_first,
                    "{} with the hidden library created first: {hidden_first}",
                    path.display()
                );
            }
        }
        Ok(())
    }

    #[test]
    fn dot_dot_after_a_link_doesnt_name_a_file_in_a_hidden_nested_root() -> anyhow::Result<()> {
        let mut layout = layout(false)?;
        let (hidden, other) = (layout.library.join("private"), layout.library.join("other"));
        fs::create_dir_all(&hidden)?;
        fs::create_dir_all(&other)?;
        insert_library(&mut layout.db, "Private", &hidden, false);
        let secret = hidden.join("song.flac");
        fs::write(&secret, "audio")?;
        let link = layout.library.join("link");
        symlink(&other, &link)?;

        let roots = layout.listener();
        assert!(refused(&roots, &link.join("../private/song.flac")));
        assert!(
            refused(&roots, &secret),
            "the nested library holds the file"
        );
        Ok(())
    }

    #[test]
    fn a_fifo_is_never_a_file_to_serve() -> anyhow::Result<()> {
        let layout = layout(true)?;
        let inside = layout.library.join("fifo.flac");
        let outside = layout.outside.join("fifo.flac");
        for fifo in [&inside, &outside] {
            assert!(Command::new("mkfifo").arg(fifo).status()?.success());
        }
        let link = layout.library.join("link.flac");
        symlink(&outside, &link)?;

        for path in [&inside, &link] {
            let err = layout.system().resolve(path).expect_err("refused");
            assert!(err.to_string().contains("not a regular file"), "{err}");
        }
        Ok(())
    }

    #[test]
    fn dot_dot_cant_leave_the_library() -> anyhow::Result<()> {
        let layout = layout(true)?;
        assert!(refused(
            &layout.system(),
            &layout.library.join("../outside/song.flac")
        ));

        // Beside the link's target, which the normalized path takes to be in the library.
        let target = layout.outside.join("albums");
        fs::create_dir_all(&target)?;
        let link = layout.library.join("linked");
        symlink(&target, &link)?;
        assert!(refused(&layout.system(), &link.join("../song.flac"),));
        fs::write(layout.library.join("song.flac"), "audio")?;
        assert!(refused(&layout.system(), &link.join("../song.flac"),));
        Ok(())
    }

    #[test]
    fn a_root_that_is_itself_a_link_compares_as_named() -> anyhow::Result<()> {
        let layout = layout(false)?;
        let parent = layout.library.parent().expect("library has a parent");
        let real = parent.join("real");
        fs::create_dir_all(&real)?;
        let alias = parent.join("alias");
        symlink(&real, &alias)?;
        fs::write(real.join("song.flac"), "audio")?;
        symlink(layout.outside.join("song.flac"), real.join("link.flac"))?;
        symlink(layout.outside.join("config.json"), real.join("x.flac"))?;

        let mut db = lyra_db::test_db::new_test_db()?;
        insert_library(&mut db, "Alias", &alias, true);
        let roots = MediaRoots::for_principal(&db, None)?;

        assert_eq!(
            roots.resolve(&alias.join("song.flac"))?,
            real.join("song.flac")
        );
        assert_eq!(
            roots.resolve(&alias.join("link.flac"))?,
            layout.outside.join("song.flac")
        );
        assert!(refused(&roots, &alias.join("x.flac")));
        assert!(refused(&roots, &real.join("link.flac")));
        Ok(())
    }

    #[test]
    fn the_covers_root_holds_what_is_in_it_and_nothing_a_link_reaches() -> anyhow::Result<()> {
        let layout = layout(true)?;
        let covers = layout.outside.join("covers");
        fs::create_dir_all(&covers)?;
        let stored = covers.join("image.jpg");
        fs::write(&stored, "image")?;
        let link = covers.join("link.flac");
        symlink(layout.outside.join("song.flac"), &link)?;

        let roots = layout.system().and_covers(covers);
        assert_eq!(roots.resolve(&stored)?, stored);
        assert!(refused(&roots, &link));
        assert!(refused(&layout.system(), &stored));
        Ok(())
    }
}

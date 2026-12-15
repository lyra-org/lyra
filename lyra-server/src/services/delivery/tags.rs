// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use agdb::DbId;
use anyhow::Context;
use lofty::{
    config::{
        ParseOptions,
        WriteOptions,
    },
    file::TaggedFileExt,
    picture::{
        MimeType,
        Picture,
        PictureType,
    },
    probe::Probe,
    tag::{
        ItemKey,
        ItemValue,
        Tag,
        TagExt,
        TagItem,
        TagType,
    },
};
use std::path::Path;

use crate::services::{
    catalog::Viewer,
    covers::{
        self,
        display::CoverFilter,
    },
    entities::{
        ResolvedCreditedArtist,
        relations,
    },
    tracks,
};

/// All catalog values contributing to a download's cache key. File tags are already
/// identified by the source version and need only be read on a cache miss.
#[derive(Debug)]
pub(crate) enum DownloadTags {
    File,
    Track {
        fields: Vec<(ItemKey, String)>,
        cover: Option<(String, String)>,
    },
}

fn artists(
    fields: &mut Vec<(ItemKey, String)>,
    key: ItemKey,
    credits: Vec<ResolvedCreditedArtist>,
) {
    for credit in credits {
        if credit.credit.credit_type == lyra_db::CreditType::Artist {
            fields.push((key, credit.artist.artist_name));
        }
    }
}

impl DownloadTags {
    pub(super) fn track(
        db: &impl lyra_db::DbAccess,
        viewer: &Viewer,
        id: DbId,
        track: lyra_db::Track,
    ) -> anyhow::Result<Self> {
        let details = tracks::list_details_for_tracks(
            db,
            viewer,
            tracks::TrackIncludes {
                artists: true,
                releases: true,
                sources: false,
            },
            vec![track],
        )?
        .pop()
        .context("missing track details")?;
        let track = details.track;
        let mut fields = vec![(ItemKey::TrackTitle, track.track_title)];
        for (key, value) in [
            (ItemKey::TrackNumber, track.track),
            (ItemKey::TrackTotal, track.track_total),
            (ItemKey::DiscNumber, track.disc),
            (ItemKey::DiscTotal, track.disc_total),
            (ItemKey::RecordingDate, track.year),
        ] {
            if let Some(value) = value {
                fields.push((key, value.to_string()));
            }
        }
        if let Some(sort) = track.sort_title {
            fields.push((ItemKey::TrackTitleSortOrder, sort));
        }
        artists(
            &mut fields,
            ItemKey::TrackArtist,
            details.artists.unwrap_or_default(),
        );
        if let Some(release) = details.releases.unwrap_or_default().into_iter().next() {
            fields.push((ItemKey::AlbumTitle, release.release_title));
            if let Some(date) = release.release_date {
                fields.push((ItemKey::ReleaseDate, date.clone()));
                if track.year.is_none() {
                    fields.push((ItemKey::RecordingDate, date));
                }
            }
            let release_id = DbId::from(release.db_id.context("release missing db id")?);
            let credits = relations::release_credited_artists_by_release(db, &[release_id])?
                .remove(&release_id)
                .unwrap_or_default();
            artists(&mut fields, ItemKey::AlbumArtist, credits);
            for genre in lyra_db::genres::get_names_for_release(db, release_id)?.unwrap_or_default()
            {
                fields.push((ItemKey::Genre, genre));
            }
        }
        let cover = covers::lookup::resolve(db, &CoverFilter::new(viewer), &[id])?
            .remove(&id)
            .map(|resolved| (resolved.cover.path, resolved.cover.hash));
        Ok(Self::Track { fields, cover })
    }

    pub(crate) fn write(self, input: &str, output: &Path, copied: bool) -> anyhow::Result<()> {
        let kind = Probe::open(output)?
            .guess_file_type()?
            .file_type()
            .context("unknown download format")?
            .primary_tag_type();
        let mut tag = Tag::new(kind);
        match self {
            Self::File => {
                let mut file = Probe::open(input)?
                    .guess_file_type()?
                    .options(ParseOptions::new().read_properties(false))
                    .read()?;
                let Some(source) = file.primary_tag().or_else(|| file.first_tag()) else {
                    return Ok(());
                };
                tag = file.remove(source.tag_type()).expect("tag just read");
                if tag.tag_type() != kind {
                    tag.re_map(kind);
                }
            }
            Self::Track { fields, cover } => {
                if copied {
                    // A copied file can carry other tags alongside its primary one, e.g. ID3v1 on MP3.
                    let file = Probe::open(output)?
                        .guess_file_type()?
                        .options(
                            ParseOptions::new()
                                .read_properties(false)
                                .read_cover_art(false),
                        )
                        .read()?;
                    for other in file
                        .tags()
                        .iter()
                        .map(Tag::tag_type)
                        .filter(|ty| *ty != kind)
                    {
                        other.remove_from_path(output, WriteOptions::default())?;
                    }
                }
                for (key, value) in fields {
                    tag.push(TagItem::new(key, ItemValue::Text(value)));
                }
                if let Some((path, hash)) = cover
                    && let Some((bytes, mime)) =
                        covers::download_cover(Path::new(&path), &hash, kind != TagType::Mp4Ilst)?
                {
                    tag.push_picture(
                        Picture::unchecked(bytes)
                            .mime_type(MimeType::from_str(mime))
                            .pic_type(PictureType::CoverFront)
                            .build(),
                    );
                }
            }
        }
        if !tag.is_empty() {
            tag.save_to_path(output, WriteOptions::default())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lofty::tag::Accessor;

    /// Checks that `path` holds the title, artist, track number and `picture` of the test's source.
    fn assert_tagged(path: &Path, picture: &[u8], name: &str) -> anyhow::Result<()> {
        let file = Probe::open(path)?.guess_file_type()?.read()?;
        let tag = file.primary_tag().unwrap();
        assert_eq!(tag.title().as_deref(), Some("File title"), "{name}");
        assert_eq!(tag.artist().as_deref(), Some("Artist"), "{name}");
        assert_eq!(tag.track(), Some(3), "{name}");
        assert_eq!(tag.pictures()[0].data(), picture, "{name}");
        Ok(())
    }

    #[test]
    fn file_tags_and_art_follow_the_audio_into_each_container() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let assets = crate::services::transcoding::testing::assets();
        let source = dir.path().join("source.flac");
        std::fs::copy(assets.join("flac-16.flac"), &source)?;
        let cover = dir.path().join("cover.png");
        image::RgbImage::new(8, 8).save(&cover)?;
        let bytes = std::fs::read(cover)?;
        let mut tag = Tag::new(TagType::VorbisComments);
        tag.set_title("File title".into());
        tag.set_artist("Artist".into());
        tag.set_track(3);
        tag.push_picture(Picture::from_reader(&mut bytes.as_slice())?);
        tag.save_to_path(&source, WriteOptions::default())?;
        for name in [
            "mp3-cbr.mp3",
            "flac-16.flac",
            "flac.ogg",
            "vorbis-stereo.ogg",
            "opus-stereo.opus",
            "aac.m4a",
            "pcm-s16.wav",
            "pcm-s16.aiff",
            "aac.aac",
            "ape-16.ape",
            "wavpack.wv",
        ] {
            let output = dir.path().join("audio.part");
            std::fs::copy(assets.join(name), &output)?;
            DownloadTags::File.write(source.to_str().unwrap(), &output, false)?;
            assert_tagged(&output, &bytes, name)?;

            // And back out of it, into another.
            let converted = dir.path().join("converted.part");
            std::fs::copy(assets.join("flac-16.flac"), &converted)?;
            DownloadTags::File.write(output.to_str().unwrap(), &converted, false)?;
            assert_tagged(&converted, &bytes, name)?;
        }
        Ok(())
    }
}

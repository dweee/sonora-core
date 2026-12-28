use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, PoisonError};

use anyhow::Result;
use async_trait::async_trait;
use music::features::AiMarks;
use music::{Track, TrackId};

use crate::client::DeezerClient;

/// The most albums kept in memory before the cache starts over.
const MAX_ALBUMS: usize = 10_000;

/// Deezer's AI marks. Deezer marks albums rather than songs, so a track counts as made by AI
/// when its album is marked, and each album's answer is kept for the rest of the session.
pub struct Marks {
    client: DeezerClient,
    albums: Mutex<HashMap<String, bool>>,
}

impl Marks {
    pub fn new(client: DeezerClient) -> Self {
        Self {
            client,
            albums: Mutex::new(HashMap::new()),
        }
    }

    fn known(&self) -> std::sync::MutexGuard<'_, HashMap<String, bool>> {
        self.albums.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[async_trait]
impl AiMarks for Marks {
    async fn made_by_ai(&self, tracks: &[Track]) -> Result<Vec<TrackId>> {
        let mut marked_albums = HashSet::new();
        let unknown: Vec<String> = {
            let known = self.known();
            let mut seen = HashSet::new();
            for album in tracks
                .iter()
                .filter_map(|track| track.album_id.as_ref())
                .map(|album| album.as_str())
            {
                match known.get(album) {
                    Some(true) => {
                        marked_albums.insert(album.to_owned());
                    }
                    Some(false) => {}
                    None => {
                        seen.insert(album);
                    }
                }
            }
            seen.into_iter().map(str::to_owned).collect()
        };
        if !unknown.is_empty() {
            let asked: Vec<&str> = unknown.iter().map(String::as_str).collect();
            let answered = self.client.albums_made_by_ai(&asked).await?;
            for (album, marked) in &answered {
                if *marked {
                    marked_albums.insert(album.clone());
                }
            }
            let mut known = self.known();
            if known.len() + answered.len() > MAX_ALBUMS {
                known.clear();
            }
            known.extend(answered);
        }
        Ok(tracks
            .iter()
            .filter(|track| {
                track
                    .album_id
                    .as_ref()
                    .is_some_and(|album| marked_albums.contains(album.as_str()))
            })
            .filter_map(|track| track.id.clone())
            .collect())
    }
}

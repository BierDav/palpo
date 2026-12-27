-- The fork already installed deletion markers and upload claims on 2026-12-10.
-- Retain any outstanding cleanup. Each row is scoped to one (origin, media ID),
-- so a legacy attempt cannot match a new UUID from an upgraded writer.
ALTER TABLE media_deletions ADD COLUMN attempt_id TEXT NOT NULL DEFAULT 'legacy';
ALTER TABLE media_deletions ALTER COLUMN attempt_id DROP DEFAULT;

-- A write may outlive a complete deletion, even for remote thumbnails
-- without local originals. Starting a deletion revokes all outstanding IDs.
CREATE TABLE media_thumbnail_publications (
    origin_server TEXT NOT NULL,
    media_id TEXT NOT NULL,
    thumbnail_id BIGINT NOT NULL,
    PRIMARY KEY (origin_server, media_id, thumbnail_id)
);

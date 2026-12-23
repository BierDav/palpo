use std::collections::HashMap;
use std::hash::Hash;
use std::io::Cursor;
use std::sync::{Arc, LazyLock, Mutex, Weak};

use bytes::Bytes;
use image::imageops::FilterType;

use crate::core::{OwnedServerName, ServerName, UnixMillis};
use crate::data::media::NewDbThumbnail;
use crate::{AppResult, MatrixError};

/// A thumbnail rendered from a stored original, or the original itself when it
/// cannot be thumbnailed.
#[derive(Debug)]
pub(crate) struct Generated {
    pub thumbnail: Option<Bytes>,
    pub original: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct GenerationKey {
    origin: OwnedServerName,
    media_id: String,
    width: u32,
    height: u32,
    crop: bool,
    method: String,
}

static GENERATIONS: LazyLock<SingleFlight<GenerationKey, Arc<Generated>>> =
    LazyLock::new(SingleFlight::default);

/// Render a thumbnail of a stored original. Concurrent requests for the same
/// thumbnail in this process share one read and one rendering. The result is
/// cached in storage in the background, so the response does not wait for the
/// storage write, and requests arriving meanwhile reuse the rendered bytes.
pub(crate) async fn generate(
    origin: &ServerName,
    media_id: &str,
    width: u32,
    height: u32,
    crop: bool,
    method: String,
) -> AppResult<Arc<Generated>> {
    let key = GenerationKey {
        origin: origin.to_owned(),
        media_id: media_id.to_owned(),
        width,
        height,
        crop,
        method,
    };
    GENERATIONS
        .run(key.clone(), async move |flight| {
            let storage_key = super::media_storage_key(&key.origin, &key.media_id);
            let (thumbnail, original) =
                render_stored(&storage_key, key.width, key.height, crop).await?;
            let generated = Arc::new(Generated {
                thumbnail: thumbnail.map(Bytes::from),
                original: Bytes::from(original),
            });
            if let Some(bytes) = generated.thumbnail.clone() {
                let record = NewDbThumbnail {
                    media_id: key.media_id.clone(),
                    origin_server: key.origin.clone(),
                    content_type: Some("image/png".to_owned()),
                    disposition_type: None,
                    file_size: bytes.len() as i64,
                    width: key.width as i32,
                    height: key.height as i32,
                    resize_method: key.method.clone(),
                    created_at: UnixMillis::now(),
                };
                // The flight stays joinable until the thumbnail is cached.
                tokio::spawn(async move {
                    let _flight = flight;
                    if let Err(error) = super::publish_thumbnail(record, &bytes).await {
                        tracing::warn!(%error, "failed to cache generated thumbnail");
                    }
                });
            }
            Ok(generated)
        })
        .await
}

/// Deduplicates concurrent work per key. The first caller runs the work; callers
/// arriving while it runs, or while a `Flight` handle is alive, get its result.
/// Errors are not shared: the next waiter runs the work itself.
pub(crate) struct SingleFlight<K, V> {
    flights: Arc<Mutex<HashMap<K, Weak<tokio::sync::OnceCell<V>>>>>,
}

impl<K, V> Default for SingleFlight<K, V> {
    fn default() -> Self {
        Self {
            flights: Default::default(),
        }
    }
}

/// Keeps a flight's result joinable while held.
pub(crate) struct Flight<K: Eq + Hash, V> {
    key: K,
    cell: Option<Arc<tokio::sync::OnceCell<V>>>,
    flights: Arc<Mutex<HashMap<K, Weak<tokio::sync::OnceCell<V>>>>>,
}

impl<K: Clone + Eq + Hash, V> Clone for Flight<K, V> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            cell: self.cell.clone(),
            flights: self.flights.clone(),
        }
    }
}

impl<K: Eq + Hash, V> Drop for Flight<K, V> {
    fn drop(&mut self) {
        let mut flights = self.flights.lock().expect("single-flight map poisoned");
        let Some(cell) = self.cell.take() else {
            return;
        };
        let weak = Arc::downgrade(&cell);
        // Every release happens under the map lock, so the last one sees zero.
        drop(cell);
        if weak.strong_count() == 0
            && flights
                .get(&self.key)
                .is_some_and(|stored| Weak::ptr_eq(stored, &weak))
        {
            flights.remove(&self.key);
        }
    }
}

impl<K: Clone + Eq + Hash, V: Clone> SingleFlight<K, V> {
    fn join(&self, key: K) -> Flight<K, V> {
        let mut flights = self.flights.lock().expect("single-flight map poisoned");
        let cell = match flights.get(&key).and_then(Weak::upgrade) {
            Some(cell) => cell,
            None => {
                let cell = Arc::new(tokio::sync::OnceCell::new());
                flights.insert(key.clone(), Arc::downgrade(&cell));
                cell
            }
        };
        Flight {
            key,
            cell: Some(cell),
            flights: self.flights.clone(),
        }
    }

    pub(crate) async fn run<F>(&self, key: K, work: F) -> AppResult<V>
    where
        F: AsyncFnOnce(Flight<K, V>) -> AppResult<V>,
    {
        let flight = self.join(key);
        let cell = flight.cell.clone().expect("joined flight has a cell");
        let handle = flight.clone();
        let value = cell.get_or_try_init(async || work(handle).await).await?;
        Ok(value.clone())
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.flights.lock().unwrap().len()
    }
}

pub(crate) async fn render_stored(
    key: &str,
    width: u32,
    height: u32,
    crop: bool,
) -> AppResult<(Option<Vec<u8>>, Vec<u8>)> {
    crate::utils::cpu::pipeline(crate::storage::read(key), move |image_data| {
        create_thumbnail(image_data, width, height, crop)
    })
    .await
}

/// Decode only inside the bounded CPU pool. Limits apply to the original image,
/// independently of the much smaller requested thumbnail dimensions.
fn create_thumbnail(
    image_data: Vec<u8>,
    width: u32,
    height: u32,
    crop: bool,
) -> AppResult<(Option<Vec<u8>>, Vec<u8>)> {
    if width == 0 || height == 0 {
        return Ok((None, image_data));
    }
    let mut reader = image::ImageReader::new(Cursor::new(&image_data)).with_guessed_format()?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(16_384);
    limits.max_image_height = Some(16_384);
    limits.max_alloc = Some(128 * 1024 * 1024);
    reader.limits(limits);
    let image = match reader.decode() {
        Ok(image) => image,
        Err(image::ImageError::Limits(_)) => {
            return Err(
                MatrixError::invalid_param("Image exceeds thumbnail decoding limits.").into(),
            );
        }
        Err(_) => return Ok((None, image_data)),
    };
    let original_width = image.width();
    let original_height = image.height();
    if width > original_width || height > original_height {
        return Ok((None, image_data));
    }
    // PNG cannot encode floating-point EXR/HDR pixels. Convert only those
    // formats before sampling: image's integer thumbnail algorithm adds a
    // rounding offset that otherwise biases float colors and transparency.
    // Retain the existing 8/16-bit paths and let image normalize float channels.
    let image = match image.color() {
        image::ColorType::Rgb32F => image::DynamicImage::ImageRgb8(image.into_rgb8()),
        image::ColorType::Rgba32F => image::DynamicImage::ImageRgba8(image.into_rgba8()),
        _ => image,
    };
    let thumbnail = if crop {
        image.resize_to_fill(width, height, FilterType::CatmullRom)
    } else {
        let (exact_width, exact_height) = {
            let ratio = u64::from(original_width) * u64::from(height);
            let nratio = u64::from(width) * u64::from(original_height);

            let use_width = nratio <= ratio;
            let intermediate = if use_width {
                u64::from(original_height) * u64::from(width) / u64::from(original_width)
            } else {
                u64::from(original_width) * u64::from(height) / u64::from(original_height)
            };
            if use_width {
                if intermediate <= u64::from(u32::MAX) {
                    (width, intermediate as u32)
                } else {
                    (
                        (u64::from(width) * u64::from(u32::MAX) / intermediate) as u32,
                        u32::MAX,
                    )
                }
            } else if intermediate <= u64::from(u32::MAX) {
                (intermediate as u32, height)
            } else {
                (
                    u32::MAX,
                    (u64::from(height) * u64::from(u32::MAX) / intermediate) as u32,
                )
            }
        };

        image.thumbnail_exact(exact_width, exact_height)
    };

    let mut thumbnail_bytes = Vec::new();
    thumbnail.write_to(
        &mut Cursor::new(&mut thumbnail_bytes),
        image::ImageFormat::Png,
    )?;
    Ok((Some(thumbnail_bytes), Vec::new()))
}

#[cfg(test)]
mod single_flight_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn concurrent_requests_share_one_generation() {
        let flights = Arc::new(SingleFlight::<u32, Arc<String>>::default());
        let runs = Arc::new(AtomicUsize::new(0));
        let tasks = (0..16)
            .map(|_| {
                let (flights, runs) = (flights.clone(), runs.clone());
                tokio::spawn(async move {
                    flights
                        .run(7, async |_flight| {
                            runs.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            Ok(Arc::new("thumbnail".to_owned()))
                        })
                        .await
                })
            })
            .collect::<Vec<_>>();
        for task in tasks {
            assert_eq!(*task.await.unwrap().unwrap(), "thumbnail");
        }
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(
            flights.len(),
            0,
            "finished flights must not stay in the map"
        );
        // A later request after every holder finished generates again.
        flights
            .run(7, async |_flight| {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new("again".to_owned()))
            })
            .await
            .unwrap();
        assert_eq!(runs.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn retained_flight_serves_late_requests_and_errors_are_not_shared() {
        let flights = SingleFlight::<u32, Arc<String>>::default();
        let mut retained = None;
        flights
            .run(1, async |flight| {
                retained = Some(flight);
                Ok(Arc::new("cached".to_owned()))
            })
            .await
            .unwrap();
        // While the background cache write holds the flight, no new generation runs.
        let late = flights
            .run(1, async |_flight| panic!("generation must be shared"))
            .await
            .unwrap();
        assert_eq!(*late, "cached");
        drop(retained);
        assert_eq!(flights.len(), 0);

        let failed = flights
            .run(2, async |_flight| {
                Err(MatrixError::invalid_param("broken image").into())
            })
            .await;
        assert!(failed.is_err());
        let recovered = flights
            .run(2, async |_flight| Ok(Arc::new("ok".to_owned())))
            .await
            .unwrap();
        assert_eq!(*recovered, "ok");
    }
}

#[cfg(test)]
mod thumbnail_cpu_tests {
    use super::*;

    fn png(width: u32, height: u32) -> Vec<u8> {
        let mut bytes = Vec::new();
        image::DynamicImage::new_rgba8(width, height)
            .write_to(&mut Cursor::new(&mut bytes), image::ImageFormat::Png)
            .unwrap();
        bytes
    }

    #[test]
    fn thumbnail_decoding_limits_apply_before_small_output_resize() {
        assert!(create_thumbnail(png(16_385, 1), 32, 1, false).is_err());
        let (generated, original) = create_thumbnail(png(200, 100), 32, 32, true).unwrap();
        assert!(original.is_empty());
        let image = image::load_from_memory(&generated.unwrap()).unwrap();
        assert_eq!((image.width(), image.height()), (32, 32));
    }

    #[test]
    fn non_images_and_original_size_requests_keep_the_original_bytes() {
        let bytes = b"not an image".to_vec();
        assert_eq!(
            create_thumbnail(bytes.clone(), 32, 32, false).unwrap(),
            (None, bytes)
        );
        let bytes = png(10, 10);
        assert_eq!(
            create_thumbnail(bytes.clone(), 32, 32, true).unwrap(),
            (None, bytes)
        );
    }

    #[test]
    fn exr_decoding_and_png_thumbnail_remain_available() {
        let pixels = image::ImageBuffer::from_pixel(17, 9, image::Rgb([0.5f32, 0.25, 0.125]));
        let mut source = Vec::new();
        image::DynamicImage::ImageRgb32F(pixels)
            .write_to(&mut Cursor::new(&mut source), image::ImageFormat::OpenExr)
            .unwrap();
        let (generated, original) = create_thumbnail(source, 8, 4, false).unwrap();
        assert!(original.is_empty());
        let thumbnail = image::load_from_memory(&generated.unwrap())
            .unwrap()
            .to_rgb8();
        assert_eq!(thumbnail.dimensions(), (7, 4));
        for pixel in thumbnail.pixels() {
            for (actual, expected) in pixel.0.into_iter().zip([128u8, 64, 32]) {
                assert!(actual.abs_diff(expected) <= 1);
            }
        }
    }

    #[test]
    fn default_avif_encoding_capability_remains_available() {
        let pixels = image::ImageBuffer::from_pixel(17, 19, image::Rgb([40u8, 80, 120]));
        let mut encoded = Vec::new();
        image::DynamicImage::ImageRgb8(pixels)
            .write_to(&mut Cursor::new(&mut encoded), image::ImageFormat::Avif)
            .unwrap();
        assert!(encoded.len() > 32);
        assert_eq!(&encoded[4..8], b"ftyp");
        assert_eq!(&encoded[8..12], b"avif");
        assert!(encoded.windows(4).any(|part| part == b"mdat"));
    }

    #[test]
    fn rgba_exr_thumbnails_preserve_alpha_and_normalize_finite_channel_bounds() {
        for (channels, expected) in [
            ([0.5f32, 0.25, 0.125, 0.5], [128u8, 64, 32, 128]),
            ([-0.25, 2.0, f32::MAX, 1.0], [0, 255, 255, 255]),
            ([0.0, 0.0, 0.0, 0.0], [0, 0, 0, 0]),
            ([0.5, 0.25, 0.125, 1.5], [128, 64, 32, 255]),
        ] {
            let pixels = image::ImageBuffer::from_pixel(17, 9, image::Rgba(channels));
            let mut source = Vec::new();
            image::DynamicImage::ImageRgba32F(pixels)
                .write_to(&mut Cursor::new(&mut source), image::ImageFormat::OpenExr)
                .unwrap();
            for crop in [false, true] {
                let (generated, original) = create_thumbnail(source.clone(), 8, 4, crop).unwrap();
                assert!(original.is_empty());
                let thumbnail = image::load_from_memory(&generated.unwrap()).unwrap();
                assert_eq!(thumbnail.color(), image::ColorType::Rgba8);
                assert_eq!(
                    (thumbnail.width(), thumbnail.height()),
                    if crop { (8, 4) } else { (7, 4) }
                );
                for pixel in thumbnail.to_rgba8().pixels() {
                    for (actual, expected) in pixel.0.into_iter().zip(expected) {
                        assert!(actual.abs_diff(expected) <= 1);
                    }
                }
            }
        }
    }

    #[test]
    fn nonfinite_exr_channels_produce_png_without_panicking() {
        for channel in [f32::NAN, f32::NEG_INFINITY, f32::INFINITY] {
            let pixels = image::ImageBuffer::from_pixel(17, 9, image::Rgba([channel; 4]));
            let mut source = Vec::new();
            image::DynamicImage::ImageRgba32F(pixels)
                .write_to(&mut Cursor::new(&mut source), image::ImageFormat::OpenExr)
                .unwrap();
            let (generated, _) = create_thumbnail(source, 8, 4, false).unwrap();
            let thumbnail = image::load_from_memory(&generated.unwrap()).unwrap();
            assert_eq!(thumbnail.color(), image::ColorType::Rgba8);
            assert_eq!((thumbnail.width(), thumbnail.height()), (7, 4));
        }
    }

    #[test]
    fn integer_png_thumbnails_keep_sixteen_bit_color_and_alpha() {
        for (source, expected) in [
            (
                image::DynamicImage::ImageRgb16(image::ImageBuffer::from_pixel(
                    17,
                    9,
                    image::Rgb([40_001u16, 30_003, 20_005]),
                )),
                [40_001u16, 30_003, 20_005, u16::MAX],
            ),
            (
                image::DynamicImage::ImageRgba16(image::ImageBuffer::from_pixel(
                    17,
                    9,
                    image::Rgba([40_001u16, 30_003, 20_005, 12_345]),
                )),
                [40_001u16, 30_003, 20_005, 12_345],
            ),
        ] {
            let color = source.color();
            let mut encoded = Vec::new();
            source
                .write_to(&mut Cursor::new(&mut encoded), image::ImageFormat::Png)
                .unwrap();
            let (generated, _) = create_thumbnail(encoded, 8, 4, false).unwrap();
            let thumbnail = image::load_from_memory(&generated.unwrap()).unwrap();
            assert_eq!(thumbnail.color(), color);
            for pixel in thumbnail.to_rgba16().pixels() {
                for (actual, expected) in pixel.0.into_iter().zip(expected) {
                    assert!(actual.abs_diff(expected) <= 1);
                }
            }
        }
    }
}

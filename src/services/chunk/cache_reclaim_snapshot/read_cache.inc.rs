// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
impl MatrixReplicaService {
    pub fn set_read_cache_max_bytes(&self, max_bytes: u64) {
        self.max_read_cache_bytes.set(max_bytes);
        self.reserve_read_cache_for_capacity();
        self.trim_read_cache_to_limit();
    }

    pub fn set_read_cache_max_cacheable_read_bytes(&self, max_bytes: u64) {
        self.max_cacheable_read_bytes.set(max_bytes);
    }

    pub fn read_cache_stats(&self) -> ReplicaReadCacheStats {
        ReplicaReadCacheStats {
            entries: self.read_cache.borrow().len() as u64,
            bytes: self.read_cache_bytes.get(),
            max_bytes: self.max_read_cache_bytes.get(),
            max_cacheable_read_bytes: self.max_cacheable_read_bytes.get(),
            hits: self.read_cache_hits.get(),
            misses: self.read_cache_misses.get(),
            evictions: self.read_cache_evictions.get(),
            corrupt_pages: self.read_cache_corrupt_pages.get(),
            corrupt_bytes: self.read_cache_corrupt_bytes.get(),
            invalidations: self.read_cache_invalidations.get(),
            invalidated_entries: self.read_cache_invalidated_entries.get(),
            invalidated_bytes: self.read_cache_invalidated_bytes.get(),
            clears: self.read_cache_clears.get(),
            cleared_entries: self.read_cache_cleared_entries.get(),
            cleared_bytes: self.read_cache_cleared_bytes.get(),
            direct_fill_pages: self.read_cache_direct_fill_pages.get(),
            direct_fill_bytes: self.read_cache_direct_fill_bytes.get(),
            compressed_fill_pages: self.read_cache_compressed_fill_pages.get(),
            compressed_fill_bytes: self.read_cache_compressed_fill_bytes.get(),
            ec_fill_pages: self.read_cache_ec_fill_pages.get(),
            ec_fill_bytes: self.read_cache_ec_fill_bytes.get(),
            uncacheable_read_pages: self.read_cache_uncacheable_read_pages.get(),
            uncacheable_read_bytes: self.read_cache_uncacheable_read_bytes.get(),
            pressure: self.max_read_cache_bytes.get() > 0
                && self.read_cache_bytes.get() >= self.max_read_cache_bytes.get(),
        }
    }

    pub fn clear_read_cache(&self) {
        let previous_entries = self.read_cache.borrow().len() as u64;
        let previous_bytes = self.read_cache_bytes.get();
        self.read_cache_clears
            .set(self.read_cache_clears.get().saturating_add(1));
        self.read_cache_cleared_entries.set(
            self.read_cache_cleared_entries
                .get()
                .saturating_add(previous_entries),
        );
        self.read_cache_cleared_bytes.set(
            self.read_cache_cleared_bytes
                .get()
                .saturating_add(previous_bytes),
        );
        let mut cache = self.read_cache.borrow_mut();
        cache.clear();
        cache.shrink_to_fit();
        drop(cache);
        let mut by_chunk = self.read_cache_by_chunk.borrow_mut();
        by_chunk.clear();
        by_chunk.shrink_to_fit();
        drop(by_chunk);
        self.read_cache_lru.borrow_mut().clear();
        self.read_cache_bytes.set(0);
    }

    fn insert_read_cache(&self, key: ReplicaReadCacheKey, result: ReplicaReadResult) {
        let bytes = result.data.len() as u64;
        if !self.can_insert_read_cache_payload(bytes) {
            return;
        }
        let last_access_sequence = self.next_read_cache_access_sequence();
        self.record_read_cache_access(last_access_sequence, key.clone());
        self.reserve_read_cache_for_capacity();
        self.read_cache_by_chunk
            .borrow_mut()
            .entry(key.0.clone())
            .or_default()
            .insert(read_cache_span(key.1, key.2));
        let mut cache = self.read_cache.borrow_mut();
        if let Some(previous) = cache.insert(
            key,
            ReplicaReadCacheEntry {
                range_digest: crate::chunk_integrity::sha256(&result.data),
                result,
                last_access_sequence,
            },
        ) {
            self.read_cache_bytes.set(
                self.read_cache_bytes
                    .get()
                    .saturating_sub(previous.result.data.len() as u64),
            );
        }
        self.read_cache_bytes
            .set(self.read_cache_bytes.get().saturating_add(bytes));
        drop(cache);
        self.trim_read_cache_to_limit();
    }

    fn reserve_read_cache_for_capacity(&self) {
        let max_bytes = self.max_read_cache_bytes.get();
        let mut cache = self.read_cache.borrow_mut();
        if max_bytes == 0 {
            if cache.is_empty() {
                cache.shrink_to_fit();
                let mut by_chunk = self.read_cache_by_chunk.borrow_mut();
                if by_chunk.is_empty() {
                    by_chunk.shrink_to_fit();
                }
            }
            return;
        }
        let configured_page_bytes = self.max_cacheable_read_bytes.get();
        let page_bytes = if configured_page_bytes == 0 {
            64 * 1024
        } else {
            configured_page_bytes.min(64 * 1024)
        };
        let estimated_pages = max_bytes.saturating_add(page_bytes - 1) / page_bytes;
        let target_entries = estimated_pages.min(1 << 20).max(1) as usize;
        let current_capacity = cache.capacity();
        if current_capacity < target_entries {
            cache.reserve(target_entries - current_capacity);
        }
        // This index contains only pages represented in the read cache. Reserving
        // for every stored page made the first cache fill allocate in proportion
        // to the corpus, even when the configured cache and read set were small.
        // Additional cached pages can still grow the index on demand.
        let chunk_index_target_entries = self.pages.len().min(target_entries).max(1);
        let mut by_chunk = self.read_cache_by_chunk.borrow_mut();
        let chunk_index_capacity = by_chunk.capacity();
        if chunk_index_capacity < chunk_index_target_entries {
            by_chunk.reserve(chunk_index_target_entries - chunk_index_capacity);
        }
    }

    /// Whether the bytes backing `[start, end)` still match what was validated.
    ///
    /// The first call for a given (write_sequence, checksum) hashes the whole payload
    /// once and memoises a hash per page; later calls hash only the pages the read
    /// covers. A damaged byte fails its page, so the caller still falls through to EC
    /// recovery exactly as a whole-chunk mismatch did.
    fn chunk_pages_valid(
        &self,
        page_id: &PageId,
        chunk: &PageState,
        start: usize,
        end: usize,
    ) -> bool {
        let page = CHUNK_VALIDATION_PAGE_BYTES;
        {
            let memo = self.page_validation.borrow();
            if let Some((sequence, checksum, hashes)) = memo.get(page_id) {
                if *sequence == chunk.write_sequence && checksum == &chunk.checksum() {
                    let first = start / page;
                    let last = end.saturating_sub(1) / page;
                    for index in first..=last {
                        let from = index * page;
                        if from >= chunk.data.len() {
                            return false;
                        }
                        let to = (from + page).min(chunk.data.len());
                        match hashes.get(index) {
                            Some(expected) if *expected == fnv1a64(&chunk.data[from..to]) => {}
                            _ => return false,
                        }
                    }
                    return true;
                }
            }
        }
        // cold: validate the whole payload once, then memoise the pages
        if !etag_matches(&chunk.data, &chunk.checksum()) {
            self.page_validation.borrow_mut().remove(page_id);
            return false;
        }
        let mut hashes = Vec::with_capacity(chunk.data.len() / page + 1);
        Self::extend_page_hashes(&chunk.data, 0, &mut hashes);
        self.page_validation.borrow_mut().insert(
            page_id.clone(),
            // `checksum()` returns an owned String; the clone was a second allocation.
            (chunk.write_sequence, chunk.checksum(), hashes),
        );
        true
    }

    /// Hashes of the validation pages of `data` from the page that starts at `from` to the end.
    /// `from` is a multiple of the page size, so every hash pushed is of a whole page except
    /// possibly the last, which is the partial page at the end of the payload.
    fn extend_page_hashes(data: &[u8], from: usize, hashes: &mut Vec<u64>) {
        let page = CHUNK_VALIDATION_PAGE_BYTES;
        debug_assert_eq!(from % page, 0);
        let mut from = from;
        while from < data.len() {
            let to = (from + page).min(data.len());
            hashes.push(fnv1a64(&data[from..to]));
            from = to;
        }
    }

    /// Takes the page's validation memo out, so a write that can prove it only appended may put
    /// a corrected one back with `carry_page_validation_over_append`.
    fn take_page_validation(&self, page_id: &PageId) -> Option<(u64, String, Vec<u64>)> {
        self.page_validation.borrow_mut().remove(page_id)
    }

    /// A WRITE THAT ONLY APPENDED KEEPS THE MEMO IT TOOK, CORRECTED FOR WHAT IT ADDED.
    ///
    /// The memo is keyed by (write_sequence, checksum), and an append changes both, so before this
    /// every append made the next read start from nothing: `chunk_pages_valid` hashed the whole
    /// payload and then every page of it again. A page filled by appends and read after each one
    /// therefore cost a read time proportional to the page, which is the shape a log that is
    /// followed while it is written has.
    ///
    /// An append leaves every byte before the old end untouched, so the hash of each page that was
    /// FULL at the old end is still the hash of that page. Those are kept. The page that held the
    /// old end was partial: its hash is the hash of its bytes so far, so it is carried on over the
    /// bytes appended to it rather than recomputed from the page's start. Anything past that page
    /// is new and is hashed from the current bytes. The memo comes out describing the page exactly
    /// as a cold build of the new payload would -- a test builds one and compares them -- so the
    /// integrity a read checks is the same: a damaged byte fails its page.
    ///
    /// It carries only a memo that described the page as it was just before this write:
    /// `prior_sequence` and `prior_checksum` are that page's, captured before the write changed
    /// them. A memo that describes anything else is dropped and the next read builds a fresh one.
    fn carry_page_validation_over_append(
        &self,
        page_id: &PageId,
        taken: (u64, String, Vec<u64>),
        prior_sequence: u64,
        prior_checksum: &str,
        bytes_before_write: usize,
        chunk: &PageState,
    ) {
        let page = CHUNK_VALIDATION_PAGE_BYTES;
        let (sequence, checksum, mut hashes) = taken;
        if sequence != prior_sequence || checksum != prior_checksum {
            return;
        }
        // The memo must have been built over exactly the bytes that were here.
        if hashes.len() != bytes_before_write.div_ceil(page) || chunk.data.len() < bytes_before_write {
            return;
        }
        let full_pages = bytes_before_write / page;
        let mut next_page_start = full_pages * page;
        if bytes_before_write > next_page_start {
            // THE PAGE THAT HELD THE OLD END WAS PARTIAL, AND ITS HASH IS A LEFT FOLD OVER ITS
            // BYTES, so the hash of the page as it is now is that hash carried on over the bytes
            // appended to it -- the identity the page checksum already relies on in `write_chunk`.
            // Rehashing the page from its start made every append cost a page of hashing to add a
            // few bytes. The bytes past this page's end are new and are hashed whole below.
            let partial_end = (next_page_start + page).min(chunk.data.len());
            hashes[full_pages] = fnv1a64_resumed(
                hashes[full_pages],
                &chunk.data[bytes_before_write..partial_end],
            );
            next_page_start += page;
        }
        Self::extend_page_hashes(&chunk.data, next_page_start, &mut hashes);
        self.page_validation
            .borrow_mut()
            .insert(page_id.clone(), (chunk.write_sequence, chunk.checksum(), hashes));
    }

    fn can_insert_read_cache_payload(&self, bytes: u64) -> bool {
        let max_bytes = self.max_read_cache_bytes.get();
        let max_cacheable = self.max_cacheable_read_bytes.get();
        bytes > 0
            && max_bytes > 0
            && bytes <= max_bytes
            && (max_cacheable == 0 || bytes <= max_cacheable)
    }

    fn remove_read_cache_entry(&self, key: &ReplicaReadCacheKey) -> Option<ReplicaReadCacheEntry> {
        let removed = self.read_cache.borrow_mut().remove(key);
        if let Some(entry) = &removed {
            let mut by_chunk = self.read_cache_by_chunk.borrow_mut();
            if let Some(keys) = by_chunk.get_mut(&key.0) {
                keys.remove(&read_cache_span(key.1, key.2));
                if keys.is_empty() {
                    by_chunk.remove(&key.0);
                }
            }
            self.read_cache_bytes.set(
                self.read_cache_bytes
                    .get()
                    .saturating_sub(entry.result.data.len() as u64),
            );
        }
        removed
    }

    fn trim_read_cache_to_limit(&self) {
        let max_bytes = self.max_read_cache_bytes.get();
        let mut cache = self.read_cache.borrow_mut();
        if self.read_cache_bytes.get() <= max_bytes {
            return;
        }
        let mut lru = self.read_cache_lru.borrow_mut();
        while self.read_cache_bytes.get() > max_bytes {
            let Some((last_access_sequence, key)) = lru.pop_front() else {
                self.read_cache_bytes.set(0);
                cache.clear();
                cache.shrink_to_fit();
                let mut by_chunk = self.read_cache_by_chunk.borrow_mut();
                by_chunk.clear();
                by_chunk.shrink_to_fit();
                break;
            };
            if cache
                .get(&key)
                .is_some_and(|entry| entry.last_access_sequence != last_access_sequence)
            {
                continue;
            }
            if let Some(removed) = cache.remove(&key) {
                let mut by_chunk = self.read_cache_by_chunk.borrow_mut();
                if let Some(keys) = by_chunk.get_mut(&key.0) {
                    keys.remove(&read_cache_span(key.1, key.2));
                    if keys.is_empty() {
                        by_chunk.remove(&key.0);
                    }
                }
                self.read_cache_bytes.set(
                    self.read_cache_bytes
                        .get()
                        .saturating_sub(removed.result.data.len() as u64),
                );
                self.read_cache_evictions
                    .set(self.read_cache_evictions.get().saturating_add(1));
            }
        }
    }

    fn next_read_cache_access_sequence(&self) -> u64 {
        let next = self.read_cache_access_sequence.get().saturating_add(1);
        self.read_cache_access_sequence.set(next);
        next
    }

    fn record_read_cache_access(&self, last_access_sequence: u64, key: ReplicaReadCacheKey) {
        let mut lru = self.read_cache_lru.borrow_mut();
        lru.push_back((last_access_sequence, key));
        let cache_len = self.read_cache.borrow().len();
        if lru.len() > cache_len.saturating_mul(4).saturating_add(1024) {
            let cache = self.read_cache.borrow();
            lru.retain(|(sequence, key)| {
                cache
                    .get(key)
                    .is_some_and(|entry| entry.last_access_sequence == *sequence)
            });
            let retained_capacity_target = cache_len.saturating_mul(2).saturating_add(1024);
            if lru.capacity() > retained_capacity_target.saturating_mul(2) {
                lru.shrink_to_fit();
            }
        }
    }
}

#[cfg(test)]
mod read_cache_index_reservation_tests {
    use super::*;

    #[test]
    fn first_cache_fill_does_not_reserve_an_index_for_the_entire_corpus() {
        let mut service = MatrixReplicaService::new();
        service.set_read_cache_max_bytes(64 * 1024);
        service.set_read_cache_max_cacheable_read_bytes(1024);
        let page = |index: u64| PageId {
            chunk_id: ChunkId::new(1, index + 1).unwrap(),
            page_index: 0,
        };
        for index in 0..8192 {
            service.write_chunk(page(index), 0, b"original").unwrap();
        }
        assert!(service.read_cache_by_chunk.borrow().is_empty());
        assert_eq!(
            service.read_chunk(&page(0), 0, 8).unwrap().data,
            b"original"
        );
        assert_eq!(service.read_cache_stats().entries, 1);
        let first_capacity = service.read_cache_by_chunk.borrow().capacity();
        assert!(
            first_capacity <= 128,
            "one cached page with a small cache reserved {first_capacity} lookup slots"
        );
        for index in 1..32 {
            assert_eq!(
                service.read_chunk(&page(index), 0, 8).unwrap().data,
                b"original"
            );
        }
        assert_eq!(service.read_cache_stats().entries, 32);
        assert_eq!(service.read_cache_by_chunk.borrow().len(), 32);
        assert_eq!(
            service.read_cache_by_chunk.borrow().capacity(),
            first_capacity
        );

        // Changing bytes must still invalidate the cached range.
        service.write_chunk(page(0), 0, b"modified").unwrap();
        assert_eq!(
            service.read_chunk(&page(0), 0, 8).unwrap().data,
            b"modified"
        );
        service.set_read_cache_max_bytes(0);
        assert_eq!(service.read_cache_stats().entries, 0);
        assert!(service.read_cache_by_chunk.borrow().is_empty());
        assert_eq!(
            service.read_chunk(&page(0), 0, 8).unwrap().data,
            b"modified"
        );
        service.clear_read_cache();
        assert_eq!(service.read_cache_by_chunk.borrow().capacity(), 0);
    }
}

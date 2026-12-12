// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use matrixobjectstore_rs::chunk_integrity::{
    digest_extent, sha256, verify_range, verify_range_digests, IntegrityError, PageRangeDigest,
};

fn compare(data: &[u8], width: usize, first: usize, count: usize) {
    let commitment = digest_extent(data, width).unwrap();
    let pages: Vec<_> = data.chunks(width).skip(first).take(count).collect();
    let observations: Vec<_> = pages.iter().map(|page| PageRangeDigest {
        length: page.len() as u64, sha256: sha256(page),
    }).collect();
    let ordinary = verify_range(&commitment.digest, commitment.digest_page.as_deref(),
        data.len() as u64, width as u64, first as u64, &pages);
    let compact = verify_range_digests(&commitment.digest, commitment.digest_page.as_deref(),
        data.len() as u64, width as u64, first as u64, &observations);
    assert_eq!(ordinary, Ok(()));
    assert_eq!(ordinary, compact);
    for at in 0..observations.len() {
        let mut wrong = observations.clone();
        wrong[at].sha256[0] ^= 1;
        assert_eq!(verify_range_digests(&commitment.digest, commitment.digest_page.as_deref(),
            data.len() as u64, width as u64, first as u64, &wrong),
            Err(IntegrityError::PageMismatch { page: (first + at) as u64 }));
        wrong[at] = observations[at].clone();
        wrong[at].length += 1;
        assert!(matches!(verify_range_digests(&commitment.digest, commitment.digest_page.as_deref(),
            data.len() as u64, width as u64, first as u64, &wrong),
            Err(IntegrityError::PageLength { .. })));
    }
}

#[test]
fn confirmed_page_digests_match_byte_verification_for_every_subrange() {
    for length in [1, 31, 32, 33, 63, 64, 65, 130] {
        let data: Vec<_> = (0..length).map(|at| (at * 19) as u8).collect();
        let pages = data.chunks(32).count();
        for first in 0..pages {
            for count in 1..=pages - first { compare(&data, 32, first, count); }
        }
    }
}

#[test]
fn confirmed_page_digests_refuse_missing_changed_and_extra_commitments() {
    let data = vec![7; 65];
    let commitment = digest_extent(&data, 32).unwrap();
    let page = PageRangeDigest { length: 32, sha256: sha256(&data[..32]) };
    assert_eq!(verify_range_digests(&commitment.digest, None, 65, 32, 0, &[page.clone()]),
        Err(IntegrityError::DigestPageMissing));
    let mut changed = commitment.digest_page.clone().unwrap();
    changed[0] ^= 1;
    assert_eq!(verify_range_digests(&commitment.digest, Some(&changed), 65, 32, 0, &[page.clone()]),
        Err(IntegrityError::DigestPageMismatch));
    changed.push(0);
    assert!(matches!(verify_range_digests(&commitment.digest, Some(&changed), 65, 32, 0, &[page]),
        Err(IntegrityError::DigestPageLength { .. })));
    let single = PageRangeDigest { length: 1, sha256: sha256(&[7]) };
    assert_eq!(verify_range_digests(&single.sha256, Some(&[]), 1, 32, 0, &[single.clone()]),
        Err(IntegrityError::UnexpectedDigestPage));
}

#[test]
fn confirmed_page_digests_refuse_invalid_geometry() {
    let page = PageRangeDigest { length: 32, sha256: sha256(&[0; 32]) };
    for (length, width, first) in [(0, 32, 0), (32, 0, 0), (32, 32, 1), (32, 32, u64::MAX)] {
        assert!(matches!(verify_range_digests(&page.sha256, None, length, width, first, &[page.clone()]),
            Err(IntegrityError::Geometry(_))));
    }
    assert!(verify_range_digests(&page.sha256, None, 32, 32, 0, &[]).is_err());
}

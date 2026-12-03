# vendored lance-index 11.0.0 worklog

Vendored unchanged in 5dc94dc and patched in through `[patch.crates-io]`, so
the diff against upstream is exactly the entries below.

- #bulk-ingest: `FlatIndex::contains_values` binary-searches a sorted
  permutation of the page, built once on first use, when the probe set is
  small next to the page (`needles * 16 < rows`). The upstream scan compared
  every row against every probe, which made a merge's dedup probe of one
  generation's B-tree quadratic in practice. Larger probe sets still scan.
  `sorted_search_matches_the_scan` checks both paths agree, nulls included.

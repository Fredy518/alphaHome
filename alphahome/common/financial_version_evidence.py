"""Explicit issuer-report resolutions, restricted to exact received payload sets.

Evidence: artifacts/alphadb_update_20261102/official_report_source.json and
600621_20260930_official_report.pdf, visually checked pages 6-8.
This is current-source selection, never a historical receipt certification.
"""

RESOLUTIONS = [{'source_table': 'tushare.fina_income',
  'business_key': {'ts_code': '600621.SH', 'end_date': '2026-09-30', 'f_ann_date': '2026-10-30'},
  'received_payload_hashes': ['1834dfb0af67007629b9412dfacb295c727fffe5eb4cf159830c87507c087034',
                              '865948d6a75f963b92c389a0252a8b842be8248cf7941ee9ad7e53ddb5b609ca'],
  'selected_payload_hash': '865948d6a75f963b92c389a0252a8b842be8248cf7941ee9ad7e53ddb5b609ca',
  'selected_comp_type': 4,
  'report_url': 'https://static.sse.com.cn/disclosure/listedinfo/announcement/c/new/2026-10-30/600621_20261030_FV51.pdf',
  'retrieved_mirror_url': 'https://file.finance.sina.com.cn/211.154.219.97:9494/MRGG/CNSESH_STOCK/2026/2026-10/2026-10-30/12680053.PDF',
  'report_sha256': 'c799282cc5fec94a5dae721f827ad407ba0d43901bcbf241a345ee8c6a28de29',
  'verified_report_pages': [6, 7, 8],
  'decision': 'Use the complete securities-format source payload matching the issuer consolidated '
              'report. No cross-version coalescing; missing total_share and unpublished EBIT stay '
              'null. Different future payloads require new evidence.',
  'observed_on': '2026-11-02',
  'historical_receipt_certified': False},
 {'source_table': 'tushare.fina_balancesheet',
  'business_key': {'ts_code': '600621.SH', 'end_date': '2026-09-30', 'f_ann_date': '2026-10-30'},
  'received_payload_hashes': ['d2df9814fafc5ea435fda92cf922c2f92da9eed5bf1b5db582e76da941cc67f3',
                              'f088d18a8a436fe0dbe0a3545df36662763d17f0ff9b70cab029f5e88dc8bba4'],
  'selected_payload_hash': 'f088d18a8a436fe0dbe0a3545df36662763d17f0ff9b70cab029f5e88dc8bba4',
  'selected_comp_type': 4,
  'report_url': 'https://static.sse.com.cn/disclosure/listedinfo/announcement/c/new/2026-10-30/600621_20261030_FV51.pdf',
  'retrieved_mirror_url': 'https://file.finance.sina.com.cn/211.154.219.97:9494/MRGG/CNSESH_STOCK/2026/2026-10/2026-10-30/12680053.PDF',
  'report_sha256': 'c799282cc5fec94a5dae721f827ad407ba0d43901bcbf241a345ee8c6a28de29',
  'verified_report_pages': [6, 7, 8],
  'decision': 'Use the complete securities-format source payload matching the issuer consolidated '
              'report. No cross-version coalescing; missing total_share and unpublished EBIT stay '
              'null. Different future payloads require new evidence.',
  'observed_on': '2026-11-02',
  'historical_receipt_certified': False},
 {'source_table': 'tushare.fina_cashflow',
  'business_key': {'ts_code': '600621.SH', 'end_date': '2026-09-30', 'f_ann_date': '2026-10-30'},
  'received_payload_hashes': ['2177a87c94c150cc97218dbd33b0cfe3637c9bde98ca61c7da24d894a9e67b71',
                              'cc915446a1f16fbcfe99a470fca6f4152b40389da0a940b4c104d1b0a181d35e'],
  'selected_payload_hash': 'cc915446a1f16fbcfe99a470fca6f4152b40389da0a940b4c104d1b0a181d35e',
  'selected_comp_type': 4,
  'report_url': 'https://static.sse.com.cn/disclosure/listedinfo/announcement/c/new/2026-10-30/600621_20261030_FV51.pdf',
  'retrieved_mirror_url': 'https://file.finance.sina.com.cn/211.154.219.97:9494/MRGG/CNSESH_STOCK/2026/2026-10/2026-10-30/12680053.PDF',
  'report_sha256': 'c799282cc5fec94a5dae721f827ad407ba0d43901bcbf241a345ee8c6a28de29',
  'verified_report_pages': [6, 7, 8],
  'decision': 'Use the complete securities-format source payload matching the issuer consolidated '
              'report. No cross-version coalescing; missing total_share and unpublished EBIT stay '
              'null. Different future payloads require new evidence.',
  'observed_on': '2026-11-02',
  'historical_receipt_certified': False}]

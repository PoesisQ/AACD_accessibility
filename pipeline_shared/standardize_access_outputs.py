import json
import re
from pathlib import Path
from shutil import copy2

import pandas as pd

ROOT = Path(r'S:\AAACDEIM')
PIPELINE_SHARED = ROOT / 'pipeline_shared'
AGENT_MD = ROOT / 'agent.md'

TASKS = [
    {
        'task_id': 'USA_CNG',
        'country_name': 'United States',
        'country_code': 'US',
        'station_type': 'CNG',
        'dataset_dir': ROOT / 'USAEV',
        'stations_source_kind': 'usa_cng_folder',
        'stations_source': ROOT / 'USAEV' / 'cng_stations_by_region',
        'best_time_csv': ROOT / 'USAEV' / '4_distance_matrix' / 'nearest_cng_stations_15k_best_time.csv',
        'all_time_csv': ROOT / 'USAEV' / '4_distance_matrix' / 'nearest_cng_stations_15k_with_time_all.csv',
        'regional_summary_source': ROOT / 'USAEV' / '4_distance_matrix' / 'analysis_outputs' / 'nearest_cng_time_by_state.csv',
        'results_root': ROOT / 'USAEV' / 'Results_USA' / 'CNG',
        'region_level_label': 'state',
        'image_sources': {
            'distribution_pdf_curve.png': ROOT / 'USAEV' / '4_distance_matrix' / 'analysis_outputs' / 'nearest_cng_time_pdf.png',
            'region_map_mean_drive_time.png': ROOT / 'USAEV' / '4_distance_matrix' / 'analysis_outputs' / 'state_maps' / 'state_map_mean_drive_time.png',
            'region_map_median_drive_time.png': ROOT / 'USAEV' / '4_distance_matrix' / 'analysis_outputs' / 'state_maps' / 'state_map_median_drive_time.png',
            'region_map_max_drive_time.png': ROOT / 'USAEV' / '4_distance_matrix' / 'analysis_outputs' / 'state_maps' / 'state_map_max_drive_time.png',
        },
    },
    {
        'task_id': 'KOR_CNG',
        'country_name': 'South Korea',
        'country_code': 'KR',
        'station_type': 'CNG',
        'dataset_dir': ROOT / 'KOR' / 'CNG',
        'stations_source_kind': 'normalized',
        'stations_source': ROOT / 'KOR' / 'CNG' / 'station_master_normalized.csv',
        'best_time_csv': ROOT / 'KOR' / 'CNG' / 'RouteCal' / 'kor_cng_best_time.csv',
        'all_time_csv': ROOT / 'KOR' / 'CNG' / 'RouteCal' / 'kor_cng_with_time_all.csv',
        'regional_summary_source': ROOT / 'KOR' / 'CNG' / 'RouteCal' / 'TimeAnalysis' / 'time_by_region.csv',
        'results_root': ROOT / 'KOR' / 'Results_Korea' / 'CNG',
        'region_level_label': 'province',
        'image_sources': {
            'distribution_pdf_curve.png': ROOT / 'KOR' / 'CNG' / 'RouteCal' / 'TimeAnalysis' / 'drive_time_pdf.png',
            'region_map_mean_drive_time.png': ROOT / 'KOR' / 'CNG' / 'RouteCal' / 'TimeAnalysis' / 'region_map_mean_drive_time.png',
            'region_map_median_drive_time.png': ROOT / 'KOR' / 'CNG' / 'RouteCal' / 'TimeAnalysis' / 'region_map_median_drive_time.png',
            'region_map_max_drive_time.png': ROOT / 'KOR' / 'CNG' / 'RouteCal' / 'TimeAnalysis' / 'region_map_max_drive_time.png',
        },
    },
    {
        'task_id': 'KOR_EV',
        'country_name': 'South Korea',
        'country_code': 'KR',
        'station_type': 'EV',
        'dataset_dir': ROOT / 'KOR' / 'EV',
        'stations_source_kind': 'normalized',
        'stations_source': ROOT / 'KOR' / 'EV' / 'station_master_normalized.csv',
        'best_time_csv': ROOT / 'KOR' / 'EV' / 'RouteCal' / 'kor_ev_best_time.csv',
        'all_time_csv': ROOT / 'KOR' / 'EV' / 'RouteCal' / 'kor_ev_with_time_all.csv',
        'regional_summary_source': ROOT / 'KOR' / 'EV' / 'RouteCal' / 'TimeAnalysis' / 'time_by_region.csv',
        'results_root': ROOT / 'KOR' / 'Results_Korea' / 'EV',
        'region_level_label': 'province',
        'image_sources': {
            'distribution_pdf_curve.png': ROOT / 'KOR' / 'EV' / 'RouteCal' / 'TimeAnalysis' / 'drive_time_pdf.png',
            'region_map_mean_drive_time.png': ROOT / 'KOR' / 'EV' / 'RouteCal' / 'TimeAnalysis' / 'region_map_mean_drive_time.png',
            'region_map_median_drive_time.png': ROOT / 'KOR' / 'EV' / 'RouteCal' / 'TimeAnalysis' / 'region_map_median_drive_time.png',
            'region_map_max_drive_time.png': ROOT / 'KOR' / 'EV' / 'RouteCal' / 'TimeAnalysis' / 'region_map_max_drive_time.png',
        },
    },
    {
        'task_id': 'KOR_HYD',
        'country_name': 'South Korea',
        'country_code': 'KR',
        'station_type': 'HYD',
        'dataset_dir': ROOT / 'KOR' / 'HYD',
        'stations_source_kind': 'normalized',
        'stations_source': ROOT / 'KOR' / 'HYD' / 'station_master_normalized.csv',
        'best_time_csv': ROOT / 'KOR' / 'HYD' / 'RouteCal' / 'kor_hyd_best_time.csv',
        'all_time_csv': ROOT / 'KOR' / 'HYD' / 'RouteCal' / 'kor_hyd_with_time_all.csv',
        'regional_summary_source': ROOT / 'KOR' / 'HYD' / 'RouteCal' / 'TimeAnalysis' / 'time_by_region.csv',
        'results_root': ROOT / 'KOR' / 'Results_Korea' / 'HYD',
        'region_level_label': 'province',
        'image_sources': {
            'distribution_pdf_curve.png': ROOT / 'KOR' / 'HYD' / 'RouteCal' / 'TimeAnalysis' / 'drive_time_pdf.png',
            'region_map_mean_drive_time.png': ROOT / 'KOR' / 'HYD' / 'RouteCal' / 'TimeAnalysis' / 'region_map_mean_drive_time.png',
            'region_map_median_drive_time.png': ROOT / 'KOR' / 'HYD' / 'RouteCal' / 'TimeAnalysis' / 'region_map_median_drive_time.png',
            'region_map_max_drive_time.png': ROOT / 'KOR' / 'HYD' / 'RouteCal' / 'TimeAnalysis' / 'region_map_max_drive_time.png',
        },
    },
    {
        'task_id': 'KOR_PTR',
        'country_name': 'South Korea',
        'country_code': 'KR',
        'station_type': 'PTR',
        'dataset_dir': ROOT / 'KOR' / 'PTR',
        'stations_source_kind': 'normalized',
        'stations_source': ROOT / 'KOR' / 'PTR' / 'station_master_normalized.csv',
        'best_time_csv': ROOT / 'KOR' / 'PTR' / 'RouteCal' / 'kor_ptr_best_time.csv',
        'all_time_csv': ROOT / 'KOR' / 'PTR' / 'RouteCal' / 'kor_ptr_with_time_all.csv',
        'regional_summary_source': ROOT / 'KOR' / 'PTR' / 'RouteCal' / 'TimeAnalysis' / 'time_by_region.csv',
        'results_root': ROOT / 'KOR' / 'Results_Korea' / 'PTR',
        'region_level_label': 'province',
        'image_sources': {
            'distribution_pdf_curve.png': ROOT / 'KOR' / 'PTR' / 'RouteCal' / 'TimeAnalysis' / 'drive_time_pdf.png',
            'region_map_mean_drive_time.png': ROOT / 'KOR' / 'PTR' / 'RouteCal' / 'TimeAnalysis' / 'region_map_mean_drive_time.png',
            'region_map_median_drive_time.png': ROOT / 'KOR' / 'PTR' / 'RouteCal' / 'TimeAnalysis' / 'region_map_median_drive_time.png',
            'region_map_max_drive_time.png': ROOT / 'KOR' / 'PTR' / 'RouteCal' / 'TimeAnalysis' / 'region_map_max_drive_time.png',
        },
    },
    {
        'task_id': 'JPN_CNG',
        'country_name': 'Japan',
        'country_code': 'JP',
        'station_type': 'CNG',
        'dataset_dir': ROOT / 'JPN' / 'CNG',
        'stations_source_kind': 'normalized',
        'stations_source': ROOT / 'JPN' / 'CNG' / 'station_master_normalized.csv',
        'best_time_csv': ROOT / 'JPN' / 'CNG' / 'RouteCal' / 'jpn_cng_best_time.csv',
        'all_time_csv': ROOT / 'JPN' / 'CNG' / 'RouteCal' / 'jpn_cng_with_time_all.csv',
        'regional_summary_source': ROOT / 'JPN' / 'CNG' / 'RouteCal' / 'TimeAnalysis' / 'time_by_region.csv',
        'results_root': ROOT / 'JPN' / 'Results_Japan' / 'CNG',
        'region_level_label': 'prefecture',
        'image_sources': {
            'distribution_pdf_curve.png': ROOT / 'JPN' / 'CNG' / 'RouteCal' / 'TimeAnalysis' / 'drive_time_pdf.png',
            'region_map_mean_drive_time.png': ROOT / 'JPN' / 'CNG' / 'RouteCal' / 'TimeAnalysis' / 'region_map_mean_drive_time.png',
            'region_map_median_drive_time.png': ROOT / 'JPN' / 'CNG' / 'RouteCal' / 'TimeAnalysis' / 'region_map_median_drive_time.png',
            'region_map_max_drive_time.png': ROOT / 'JPN' / 'CNG' / 'RouteCal' / 'TimeAnalysis' / 'region_map_max_drive_time.png',
        },
    },
    {
        'task_id': 'JPN_EV',
        'country_name': 'Japan',
        'country_code': 'JP',
        'station_type': 'EV',
        'dataset_dir': ROOT / 'JPN' / 'EV',
        'stations_source_kind': 'normalized',
        'stations_source': ROOT / 'JPN' / 'EV' / 'station_master_normalized.csv',
        'best_time_csv': ROOT / 'JPN' / 'EV' / 'RouteCal' / 'jpn_ev_best_time.csv',
        'all_time_csv': ROOT / 'JPN' / 'EV' / 'RouteCal' / 'jpn_ev_with_time_all.csv',
        'regional_summary_source': ROOT / 'JPN' / 'EV' / 'RouteCal' / 'TimeAnalysis' / 'time_by_region.csv',
        'results_root': ROOT / 'JPN' / 'Results_Japan' / 'EV',
        'region_level_label': 'prefecture',
        'image_sources': {
            'distribution_pdf_curve.png': ROOT / 'JPN' / 'EV' / 'RouteCal' / 'TimeAnalysis' / 'drive_time_pdf.png',
            'region_map_mean_drive_time.png': ROOT / 'JPN' / 'EV' / 'RouteCal' / 'TimeAnalysis' / 'region_map_mean_drive_time.png',
            'region_map_median_drive_time.png': ROOT / 'JPN' / 'EV' / 'RouteCal' / 'TimeAnalysis' / 'region_map_median_drive_time.png',
            'region_map_max_drive_time.png': ROOT / 'JPN' / 'EV' / 'RouteCal' / 'TimeAnalysis' / 'region_map_max_drive_time.png',
        },
    },
    {
        'task_id': 'JPN_HYD',
        'country_name': 'Japan',
        'country_code': 'JP',
        'station_type': 'HYD',
        'dataset_dir': ROOT / 'JPN' / 'HYD',
        'stations_source_kind': 'normalized',
        'stations_source': ROOT / 'JPN' / 'HYD' / 'station_master_normalized.csv',
        'best_time_csv': ROOT / 'JPN' / 'HYD' / 'RouteCal' / 'jpn_hyd_best_time.csv',
        'all_time_csv': ROOT / 'JPN' / 'HYD' / 'RouteCal' / 'jpn_hyd_with_time_all.csv',
        'regional_summary_source': ROOT / 'JPN' / 'HYD' / 'RouteCal' / 'TimeAnalysis' / 'time_by_region.csv',
        'results_root': ROOT / 'JPN' / 'Results_Japan' / 'HYD',
        'region_level_label': 'prefecture',
        'image_sources': {
            'distribution_pdf_curve.png': ROOT / 'JPN' / 'HYD' / 'RouteCal' / 'TimeAnalysis' / 'drive_time_pdf.png',
            'region_map_mean_drive_time.png': ROOT / 'JPN' / 'HYD' / 'RouteCal' / 'TimeAnalysis' / 'region_map_mean_drive_time.png',
            'region_map_median_drive_time.png': ROOT / 'JPN' / 'HYD' / 'RouteCal' / 'TimeAnalysis' / 'region_map_median_drive_time.png',
            'region_map_max_drive_time.png': ROOT / 'JPN' / 'HYD' / 'RouteCal' / 'TimeAnalysis' / 'region_map_max_drive_time.png',
        },
    },
    {
        'task_id': 'JPN_PTR',
        'country_name': 'Japan',
        'country_code': 'JP',
        'station_type': 'PTR',
        'dataset_dir': ROOT / 'JPN' / 'PTR',
        'stations_source_kind': 'normalized',
        'stations_source': ROOT / 'JPN' / 'PTR' / 'station_master_normalized.csv',
        'best_time_csv': ROOT / 'JPN' / 'PTR' / 'RouteCal' / 'jpn_ptr_best_time.csv',
        'all_time_csv': ROOT / 'JPN' / 'PTR' / 'RouteCal' / 'jpn_ptr_with_time_all.csv',
        'regional_summary_source': ROOT / 'JPN' / 'PTR' / 'RouteCal' / 'TimeAnalysis' / 'time_by_region.csv',
        'results_root': ROOT / 'JPN' / 'Results_Japan' / 'PTR',
        'region_level_label': 'prefecture',
        'image_sources': {
            'distribution_pdf_curve.png': ROOT / 'JPN' / 'PTR' / 'RouteCal' / 'TimeAnalysis' / 'drive_time_pdf.png',
            'region_map_mean_drive_time.png': ROOT / 'JPN' / 'PTR' / 'RouteCal' / 'TimeAnalysis' / 'region_map_mean_drive_time.png',
            'region_map_median_drive_time.png': ROOT / 'JPN' / 'PTR' / 'RouteCal' / 'TimeAnalysis' / 'region_map_median_drive_time.png',
            'region_map_max_drive_time.png': ROOT / 'JPN' / 'PTR' / 'RouteCal' / 'TimeAnalysis' / 'region_map_max_drive_time.png',
        },
    },
]

KOREA_REGION1_SUFFIXES = ('특별시', '광역시', '특별자치시', '특별자치도', '도')
KOREA_REGION2_SUFFIXES = ('시', '군', '구')
KOREA_REGION3_SUFFIXES = ('시', '군', '구', '읍', '면', '동', '리')
KOREA_REGION1_ALIASES = {
    '서울': '서울특별시',
    '부산': '부산광역시',
    '대구': '대구광역시',
    '인천': '인천광역시',
    '광주': '광주광역시',
    '대전': '대전광역시',
    '울산': '울산광역시',
    '세종': '세종특별자치시',
    '경기': '경기도',
    '강원': '강원특별자치도',
    '충북': '충청북도',
    '충남': '충청남도',
    '전북': '전북특별자치도',
    '전남': '전라남도',
    '경북': '경상북도',
    '경남': '경상남도',
    '제주': '제주특별자치도',
}
JAPAN_PREFECTURES_EN = [
    'Hokkaido', 'Aomori', 'Iwate', 'Miyagi', 'Akita', 'Yamagata', 'Fukushima', 'Ibaraki', 'Tochigi', 'Gunma',
    'Saitama', 'Chiba', 'Tokyo', 'Kanagawa', 'Niigata', 'Toyama', 'Ishikawa', 'Fukui', 'Yamanashi', 'Nagano',
    'Gifu', 'Shizuoka', 'Aichi', 'Mie', 'Shiga', 'Kyoto', 'Osaka', 'Hyogo', 'Nara', 'Wakayama',
    'Tottori', 'Shimane', 'Okayama', 'Hiroshima', 'Yamaguchi', 'Tokushima', 'Kagawa', 'Ehime', 'Kochi', 'Fukuoka',
    'Saga', 'Nagasaki', 'Kumamoto', 'Oita', 'Miyazaki', 'Kagoshima', 'Okinawa',
]


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def read_csv(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, low_memory=False)


def blank_series(index) -> pd.Series:
    return pd.Series('', index=index, dtype='object')


def first_existing(df: pd.DataFrame, names) -> pd.Series:
    for name in names:
        if name in df.columns:
            return df[name]
    return blank_series(df.index)


def clean_text_value(value) -> str:
    if pd.isna(value):
        return ''
    text = str(value).replace('　', ' ')
    text = re.sub(r'\s+', ' ', text).strip()
    return '' if text.lower() == 'nan' else text


def clean_text_series(series: pd.Series) -> pd.Series:
    return series.map(clean_text_value)


def parse_korean_address_value(value):
    text = clean_text_value(value)
    if not text:
        return '', '', ''
    tokens = re.split(r'\s+', text)
    first = tokens[0] if tokens else ''
    region1 = KOREA_REGION1_ALIASES.get(first, first if first.endswith(KOREA_REGION1_SUFFIXES) else '')
    remainder = tokens[1:] if region1 else tokens
    region2 = ''
    region3 = ''
    if remainder:
        first_admin = remainder[0]
        if first_admin.endswith(KOREA_REGION2_SUFFIXES) or first_admin.endswith(('읍', '면', '동', '리')):
            region2 = first_admin
    if len(remainder) > 1 and remainder[1].endswith(KOREA_REGION3_SUFFIXES):
        region3 = remainder[1]
    return region1, region2, region3


def extract_japanese_admin_from_suffix(prefix_text: str):
    tokens = [token for token in re.split(r'[\s,]+', prefix_text.strip()) if token]
    admin_tokens = []
    while tokens and re.search(r'[市区町村郡]$', tokens[-1]):
        admin_tokens.append(tokens.pop())
    admin_tokens = list(reversed(admin_tokens))

    region2 = ''
    region3 = ''
    if admin_tokens:
        if len(admin_tokens) >= 2 and admin_tokens[0].endswith('郡') and admin_tokens[1].endswith(('町', '村')):
            region2 = admin_tokens[0] + admin_tokens[1]
            if len(admin_tokens) >= 3:
                region3 = admin_tokens[2]
        elif len(admin_tokens) >= 2 and admin_tokens[0].endswith('市') and admin_tokens[1].endswith('区'):
            region2 = admin_tokens[0] + admin_tokens[1]
            if len(admin_tokens) >= 3:
                region3 = admin_tokens[2]
        else:
            region2 = admin_tokens[0]
            if len(admin_tokens) >= 2:
                region3 = admin_tokens[1]

    if not region3 and tokens:
        candidate = tokens[-1]
        if not re.search(r'[0-9０-９]', candidate) and len(candidate) <= 20:
            region3 = candidate
    return region2, region3


def parse_japan_address_value(value):
    text = clean_text_value(value)
    text = re.sub(r'^日本、?', '', text)
    text = re.sub(r'^〒?\d{3}-\d{4}\s*', '', text)
    text = re.sub(r'[, ]?\d{3}-\d{4}$', '', text).strip(' 、,')
    if not text:
        return '', '', ''

    if ',' in text and re.search(r'[A-Za-z]', text):
        parts = [part.strip() for part in text.split(',') if part.strip()]
        if len(parts) >= 2:
            region1 = re.sub(r'\s+\d+$', '', parts[-1]).strip()
            region2 = parts[-2].strip()
            return region1, region2, ''

    tokens = [token for token in re.split(r'\s+', text) if token]
    for idx, token in enumerate(tokens):
        if token.endswith(('都', '道', '府', '県')):
            region1 = token
            if idx == 0:
                remainder = text[len(region1):].strip()
                municipality_patterns = [
                    r'^(.+?郡.+?[町村])',
                    r'^(.+?市.+?区)',
                    r'^(.+?市)',
                    r'^(.+?区)',
                    r'^(.+?町)',
                    r'^(.+?村)',
                ]
                region2 = ''
                region3 = ''
                for pattern in municipality_patterns:
                    match = re.match(pattern, remainder)
                    if match:
                        region2 = match.group(1)
                        remainder = remainder[len(region2):].strip()
                        break
                remainder = remainder.lstrip(' 、,')
                for pattern in [r'^(.+?[区町村])', r'^(.+?丁目)']:
                    match = re.match(pattern, remainder)
                    if match:
                        region3 = match.group(1)
                        break
                return region1, region2, region3
            prefix = ' '.join(tokens[:idx]).strip(' 、,')
            region2, region3 = extract_japanese_admin_from_suffix(prefix)
            return region1, region2, region3

    match_pref = re.match(r'^(.+?[都道府県])', text)
    if match_pref:
        region1 = match_pref.group(1)
        remainder = text[len(region1):].strip()
        municipality_patterns = [
            r'^(.+?郡.+?[町村])',
            r'^(.+?市.+?区)',
            r'^(.+?市)',
            r'^(.+?区)',
            r'^(.+?町)',
            r'^(.+?村)',
        ]
        region2 = ''
        region3 = ''
        for pattern in municipality_patterns:
            match = re.match(pattern, remainder)
            if match:
                region2 = match.group(1)
                remainder = remainder[len(region2):].strip()
                break
        remainder = remainder.lstrip(' 、,')
        for pattern in [r'^(.+?[区町村])', r'^(.+?丁目)']:
            match = re.match(pattern, remainder)
            if match:
                region3 = match.group(1)
                break
        return region1, region2, region3

    if ',' in text and re.search(r'[A-Za-z]', text):
        parts = [part.strip() for part in text.split(',') if part.strip()]
        if len(parts) >= 2:
            return parts[-1], parts[-2], ''

    for prefecture in JAPAN_PREFECTURES_EN:
        match = re.search(rf'(?<![A-Za-z]){prefecture}(?![A-Za-z])', text)
        if match:
            region1 = prefecture
            prefix = text[:match.start()].strip(' ,')
            parts = [part.strip() for part in prefix.split(',') if part.strip()]
            region2 = parts[-1] if parts else ''
            return region1, region2, ''

    return '', '', ''

def parse_region_series_from_address(address_series: pd.Series, country_code: str):
    if country_code == 'KR':
        parsed = [parse_korean_address_value(value) for value in address_series]
    elif country_code == 'JP':
        parsed = [parse_japan_address_value(value) for value in address_series]
    else:
        parsed = [('', '', '') for _ in range(len(address_series))]
    return (
        pd.Series([item[0] for item in parsed], index=address_series.index, dtype='object'),
        pd.Series([item[1] for item in parsed], index=address_series.index, dtype='object'),
        pd.Series([item[2] for item in parsed], index=address_series.index, dtype='object'),
    )


def region_cols_from_station_df(df: pd.DataFrame, task: dict, address_series: pd.Series):
    region1 = clean_text_series(first_existing(df, ['subregion', 'source_sido_nm', 'prefecture', 'kakao_region_1depth_name']))
    region2 = clean_text_series(first_existing(df, ['city', 'source_sigungu_nm', 'kakao_region_2depth_name']))
    region3 = clean_text_series(first_existing(df, ['kakao_region_3depth_name']))

    parsed1, parsed2, parsed3 = parse_region_series_from_address(address_series, task['country_code'])
    region1 = region1.where(region1 != '', clean_text_series(parsed1))
    region2 = region2.where(region2 != '', clean_text_series(parsed2))
    region3 = region3.where(region3 != '', clean_text_series(parsed3))
    return region1, region2, region3


def build_station_table(task):
    if task['stations_source_kind'] == 'normalized':
        source_df = read_csv(task['stations_source'])
    else:
        csvs = sorted(task['stations_source'].glob('*.csv'))
        frames = [read_csv(path) for path in csvs]
        source_df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        if 'station_id' in source_df.columns:
            source_df = source_df.drop_duplicates(subset=['station_id']).reset_index(drop=True)

    station_id = clean_text_series(first_existing(source_df, ['station_id', 'resource_name']))
    station_name = clean_text_series(first_existing(source_df, ['station_name', 'name']))
    station_lon = pd.to_numeric(first_existing(source_df, ['lon', 'longitude']), errors='coerce')
    station_lat = pd.to_numeric(first_existing(source_df, ['lat', 'latitude']), errors='coerce')
    station_address = clean_text_series(first_existing(source_df, ['address', 'street_address', 'geocode_formatted_address']))
    region1, region2, region3 = region_cols_from_station_df(source_df, task, station_address)

    table = pd.DataFrame({
        'task_id': task['task_id'],
        'country_name': task['country_name'],
        'country_code': task['country_code'],
        'station_type': task['station_type'],
        'station_id': station_id,
        'station_name': station_name,
        'station_lon': station_lon,
        'station_lat': station_lat,
        'station_address': station_address,
        'region_level_1': region1,
        'region_level_2': region2,
        'region_level_3': region3,
        'source_station_table': str(task['stations_source']),
    })

    table = table.loc[table['station_name'] != ''].copy()
    table = table.loc[table['station_lon'].notna() & table['station_lat'].notna()].copy()
    table = table.sort_values(['station_name', 'station_lon', 'station_lat', 'station_id']).reset_index(drop=True)
    table = table.drop_duplicates(subset=['station_name', 'station_lon', 'station_lat', 'station_address'], keep='first').reset_index(drop=True)
    return table


def infer_provider(task_id: str) -> str:
    return 'Kakao' if task_id.startswith('KOR_') else 'Google'


def build_point_times_table(task):
    best_df = read_csv(task['best_time_csv'])

    origin_region_name = clean_text_series(best_df.get('origin_region_name', best_df.get('origin_subregion', blank_series(best_df.index))))
    origin_region_code = clean_text_series(best_df.get('origin_region_code', best_df.get('origin_subregion_code', blank_series(best_df.index))))
    station_region_name = clean_text_series(best_df.get('station_subregion', best_df.get('station_source_sido_nm', best_df.get('station_prefecture', best_df.get('station_kakao_region_1depth_name', blank_series(best_df.index))))))
    station_region_code = clean_text_series(best_df.get('station_subregion_code', blank_series(best_df.index)))
    station_address = clean_text_series(best_df.get('station_address', best_df.get('station_street_address', blank_series(best_df.index))))

    table = pd.DataFrame({
        'task_id': task['task_id'],
        'country_name': task['country_name'],
        'country_code': task['country_code'],
        'station_type': task['station_type'],
        'route_provider': infer_provider(task['task_id']),
        'origin_index': pd.to_numeric(best_df['origin_index'], errors='coerce').astype('Int64'),
        'origin_region_name': origin_region_name,
        'origin_region_code': origin_region_code,
        'origin_road_type': clean_text_series(best_df.get('origin_highway', blank_series(best_df.index))),
        'origin_lon': pd.to_numeric(best_df['origin_lon'], errors='coerce'),
        'origin_lat': pd.to_numeric(best_df['origin_lat'], errors='coerce'),
        'selected_station_id': clean_text_series(best_df.get('station_id', blank_series(best_df.index))),
        'selected_station_name': clean_text_series(best_df.get('station_name', blank_series(best_df.index))),
        'selected_station_lon': pd.to_numeric(best_df['station_lon'], errors='coerce'),
        'selected_station_lat': pd.to_numeric(best_df['station_lat'], errors='coerce'),
        'selected_station_region_name': station_region_name,
        'selected_station_region_code': station_region_code,
        'selected_station_address': station_address,
        'selected_rank_after_time_compare': pd.to_numeric(best_df.get('rank', pd.Series(pd.NA, index=best_df.index)), errors='coerce').astype('Int64'),
        'euclidean_distance_km': pd.to_numeric(best_df.get('euclidean_km', pd.Series(float('nan'), index=best_df.index)), errors='coerce'),
        'driving_time_sec': pd.to_numeric(best_df.get('driving_time_sec', pd.Series(float('nan'), index=best_df.index)), errors='coerce'),
        'driving_time_min': pd.to_numeric(best_df.get('driving_time_min', pd.Series(float('nan'), index=best_df.index)), errors='coerce'),
        'query_status': clean_text_series(best_df.get('query_status', blank_series(best_df.index))),
        'source_best_time_table': str(task['best_time_csv']),
    })
    return table.sort_values(['origin_index']).reset_index(drop=True)


def build_overall_summary_table(task, point_times_df):
    all_df = read_csv(task['all_time_csv'])
    candidate_status = clean_text_series(all_df['query_status']) if 'query_status' in all_df.columns else blank_series(all_df.index)
    candidate_success = int((candidate_status == 'SUCCESS').sum())
    candidate_failure = int(((candidate_status != '') & (candidate_status != 'SUCCESS')).sum())

    success_mask = (point_times_df['query_status'] == 'SUCCESS') & point_times_df['driving_time_min'].notna()
    success_values = point_times_df.loc[success_mask, 'driving_time_min'].astype(float)

    summary = {
        'task_id': task['task_id'],
        'country_name': task['country_name'],
        'country_code': task['country_code'],
        'station_type': task['station_type'],
        'route_provider': infer_provider(task['task_id']),
        'region_level_label': task['region_level_label'],
        'total_candidate_rows': int(len(all_df)),
        'total_final_rows': int(len(point_times_df)),
        'unique_origins': int(point_times_df['origin_index'].nunique()),
        'candidate_success_rows': candidate_success,
        'candidate_failure_rows': candidate_failure,
        'final_success_rows': int(success_mask.sum()),
        'final_failure_rows': int((~success_mask).sum()),
        'final_success_rate': float(success_mask.mean()),
        'min_drive_min': float(success_values.min()) if not success_values.empty else None,
        'mean_drive_min': float(success_values.mean()) if not success_values.empty else None,
        'median_drive_min': float(success_values.median()) if not success_values.empty else None,
        'max_drive_min': float(success_values.max()) if not success_values.empty else None,
        'std_drive_min': float(success_values.std(ddof=1)) if len(success_values) > 1 else (0.0 if len(success_values) == 1 else None),
        'p10_drive_min': float(success_values.quantile(0.10)) if not success_values.empty else None,
        'p25_drive_min': float(success_values.quantile(0.25)) if not success_values.empty else None,
        'p75_drive_min': float(success_values.quantile(0.75)) if not success_values.empty else None,
        'p90_drive_min': float(success_values.quantile(0.90)) if not success_values.empty else None,
        'source_final_points_table': str(task['best_time_csv']),
        'source_all_candidates_table': str(task['all_time_csv']),
    }
    return pd.DataFrame([summary])


def build_region_summary_table(task):
    src = read_csv(task['regional_summary_source'])
    if task['task_id'] == 'USA_CNG':
        table = pd.DataFrame({
            'task_id': task['task_id'],
            'country_name': task['country_name'],
            'country_code': task['country_code'],
            'station_type': task['station_type'],
            'region_level_label': task['region_level_label'],
            'region_code': clean_text_series(src['origin_subregion_code']),
            'region_name': clean_text_series(src['origin_subregion']),
            'region_name_english': clean_text_series(src['origin_subregion']),
            'sample_count': pd.to_numeric(src['point_count'], errors='coerce').astype('Int64'),
            'mean_drive_min': pd.to_numeric(src['mean_drive_min'], errors='coerce'),
            'median_drive_min': pd.to_numeric(src['median_drive_min'], errors='coerce'),
            'min_drive_min': pd.Series([pd.NA] * len(src), dtype='Float64'),
            'max_drive_min': pd.to_numeric(src['max_drive_min'], errors='coerce'),
            'std_drive_min': pd.Series([pd.NA] * len(src), dtype='Float64'),
            'p90_drive_min': pd.to_numeric(src['p90_drive_min'], errors='coerce'),
            'source_region_summary_table': str(task['regional_summary_source']),
        })
    else:
        table = pd.DataFrame({
            'task_id': task['task_id'],
            'country_name': task['country_name'],
            'country_code': task['country_code'],
            'station_type': task['station_type'],
            'region_level_label': task['region_level_label'],
            'region_code': clean_text_series(src['origin_region_code']),
            'region_name': clean_text_series(src['origin_region_name']),
            'region_name_english': clean_text_series(src.get('origin_region_name_eng', src['origin_region_name'])),
            'sample_count': pd.to_numeric(src['sample_count'], errors='coerce').astype('Int64'),
            'mean_drive_min': pd.to_numeric(src['mean_drive_min'], errors='coerce'),
            'median_drive_min': pd.to_numeric(src['median_drive_min'], errors='coerce'),
            'min_drive_min': pd.to_numeric(src['min_drive_min'], errors='coerce'),
            'max_drive_min': pd.to_numeric(src['max_drive_min'], errors='coerce'),
            'std_drive_min': pd.to_numeric(src['std_drive_min'], errors='coerce'),
            'p90_drive_min': pd.to_numeric(src['p90_drive_min'], errors='coerce'),
            'source_region_summary_table': str(task['regional_summary_source']),
        })
    return table.sort_values(['region_name']).reset_index(drop=True)


def write_csv(df: pd.DataFrame, path: Path):
    ensure_dir(path.parent)
    df.to_csv(path, index=False, encoding='utf-8-sig')


def copy_standard_images(task):
    for target_name, src in task['image_sources'].items():
        if src.exists():
            copy2(src, task['results_root'] / target_name)


def build_manifest(manifest_rows):
    manifest_path = PIPELINE_SHARED / 'standardized_outputs_manifest.json'
    ensure_dir(manifest_path.parent)
    manifest = {'status': 'completed', 'generated_outputs': manifest_rows}
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding='utf-8')


def append_agent_guidance():
    addition = """

## Standardized Tables And Paths

为便于跨国家、跨站点类型复用代码和人工核查，当前统一新增以下标准化输出，不修改原始表格，只新增标准化副本：

1. 每个任务目录新增 `Stations` 文件夹。
   - `USAEV/Stations/stations_us_cng_standardized.csv`
   - `KOR/<TYPE>/Stations/stations_kr_<type>_standardized.csv`
   - `JPN/<TYPE>/Stations/stations_jp_<type>_standardized.csv`
   - 统一字段：`task_id, country_name, country_code, station_type, station_id, station_name, station_lon, station_lat, station_address, region_level_1, region_level_2, region_level_3, source_station_table`
   - 这些表始终以“站点”为粒度，统一按 `station_name, station_lon, station_lat, station_id` 排序，并按 `(station_name, station_lon, station_lat, station_address)` 去重，尽量避开充电桩、加油枪、重复抓取结果造成的伪重复。
   - `region_level_1/2/3` 优先沿用原始结构化列；如果原表没有这些列，则从地址字符串中按国家规则解析补齐，减少语言、列名和编码差异带来的混乱。

2. 每个国家新增或复用 `Results_<Country>` 文件夹，并在各站点子目录下统一放置标准化结果表。
   - `Results_USA/CNG/`
   - `Results_Korea/<TYPE>/`
   - `Results_Japan/<TYPE>/`

3. 每个结果子目录统一使用以下命名：
   - `point_times_standardized.csv`：每个模拟点最终保留的一条最短时间结果
   - `overall_summary_standardized.csv`：全样本层面的均值、中位数、最大值、成功率等汇总
   - `regional_summary_standardized.csv`：区域层面的均值、中位数、最大值等汇总
   - `distribution_pdf_curve.png`：最终时间分布的 PDF 曲线图
   - `region_map_mean_drive_time.png`
   - `region_map_median_drive_time.png`
   - `region_map_max_drive_time.png`

4. 三类标准化结果表统一字段如下：
   - `point_times_standardized.csv`：`task_id, country_name, country_code, station_type, route_provider, origin_index, origin_region_name, origin_region_code, origin_road_type, origin_lon, origin_lat, selected_station_id, selected_station_name, selected_station_lon, selected_station_lat, selected_station_region_name, selected_station_region_code, selected_station_address, selected_rank_after_time_compare, euclidean_distance_km, driving_time_sec, driving_time_min, query_status, source_best_time_table`
   - `overall_summary_standardized.csv`：`task_id, country_name, country_code, station_type, route_provider, region_level_label, total_candidate_rows, total_final_rows, unique_origins, candidate_success_rows, candidate_failure_rows, final_success_rows, final_failure_rows, final_success_rate, min_drive_min, mean_drive_min, median_drive_min, max_drive_min, std_drive_min, p10_drive_min, p25_drive_min, p75_drive_min, p90_drive_min, source_final_points_table, source_all_candidates_table`
   - `regional_summary_standardized.csv`：`task_id, country_name, country_code, station_type, region_level_label, region_code, region_name, region_name_english, sample_count, mean_drive_min, median_drive_min, min_drive_min, max_drive_min, std_drive_min, p90_drive_min, source_region_summary_table`

5. 后续新增国家或站点类型时，优先复用这套标准化命名和目录布局，不再直接依赖原始来源表的语言、列名、编码或站桩级别差异。
"""
    text = AGENT_MD.read_text(encoding='utf-8')
    marker = '## Standardized Tables And Paths'
    if marker in text:
        text = text.split(marker)[0].rstrip() + addition + '\n'
    else:
        text = text.rstrip() + addition + '\n'
    AGENT_MD.write_text(text, encoding='utf-8')


manifest_rows = []
for task in TASKS:
    stations_dir = task['dataset_dir'] / 'Stations'
    ensure_dir(stations_dir)
    stations_name = f"stations_{task['country_code'].lower()}_{task['station_type'].lower()}_standardized.csv"
    stations_path = stations_dir / stations_name

    stations_df = build_station_table(task)
    write_csv(stations_df, stations_path)

    point_times_df = build_point_times_table(task)
    overall_df = build_overall_summary_table(task, point_times_df)
    regional_df = build_region_summary_table(task)

    ensure_dir(task['results_root'])
    write_csv(point_times_df, task['results_root'] / 'point_times_standardized.csv')
    write_csv(overall_df, task['results_root'] / 'overall_summary_standardized.csv')
    write_csv(regional_df, task['results_root'] / 'regional_summary_standardized.csv')
    copy_standard_images(task)

    manifest_rows.append({
        'task_id': task['task_id'],
        'stations_csv': str(stations_path),
        'stations_row_count': int(len(stations_df)),
        'point_times_csv': str(task['results_root'] / 'point_times_standardized.csv'),
        'overall_summary_csv': str(task['results_root'] / 'overall_summary_standardized.csv'),
        'regional_summary_csv': str(task['results_root'] / 'regional_summary_standardized.csv'),
    })

build_manifest(manifest_rows)
append_agent_guidance()
print(json.dumps({'status': 'completed', 'task_count': len(TASKS)}, ensure_ascii=False, indent=2))

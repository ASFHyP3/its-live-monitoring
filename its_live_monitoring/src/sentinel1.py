"""Functions to support Sentinel-1 processing."""

import json
import logging
from datetime import datetime, timedelta
from itertools import chain
from pathlib import Path

import asf_search as asf
import geopandas as gpd
import pandas as pd
import requests
from asf_search.ASFProduct import ASFProduct
from shapely import to_wkt

import config


log = logging.getLogger('its_live_monitoring')
log.setLevel(config.LOGGING_LEVEL)

OPERA_FRAMES_TO_BURST_IDS = json.loads(
    (Path(__file__).parent / 'data' / 'sentinel1_opera_frame_to_burst_ids.json').read_text()
)
BURST_IDS_TO_OPERA_FRAMES = json.loads(
    (Path(__file__).parent / 'data' / 'sentinel1_burst_id_to_opera_frame_ids.json').read_text()
)
SENTINEL1_BURSTS_TO_PROCESS = json.loads(
    (Path(__file__).parent / 'data' / 'sentinel1_tiles_to_process.json').read_text()
)
SENTINEL1_MAX_PAIR_SEPARATION_IN_DAYS = 13


def get_safe_acquisition_times(safe_name: str) -> tuple[datetime, datetime]:
    """Get the start and stop times for a Sentinel-1 SLC from the SAFE name."""
    if not safe_name.startswith('S1'):
        raise ValueError(f'Only Sentinel-1 SAFEs are supported: {safe_name}')

    start_time = datetime.strptime(safe_name[17:32], '%Y%m%dT%H%M%S')
    stop_time = datetime.strptime(safe_name[33:48], '%Y%m%dT%H%M%S')
    return start_time, stop_time


def check_sentinel1_orbit_exists(scene: str) -> bool:
    """Check that an orbit file is available for a Sentinel-1 SLC."""
    api_url = 'https://s1-orbits.asf.alaska.edu/scene/'

    with requests.get(api_url + scene, stream=True) as response:
        try:
            response.raise_for_status()
            return True
        except requests.exceptions.HTTPError:
            return False


def get_sentinel1_cmr_item(scene: str) -> ASFProduct:
    """Get the CMR Metadata fora  given Sentinel-1 Burst granule."""
    results = asf.granule_search(scene)

    if len(results) == 0:
        raise ValueError(f'Sentinel-1 Burst {scene} could not be found')

    return results[0]


def product_qualifies_for_sentinel1_processing(product: ASFProduct, log_level: int = logging.DEBUG) -> bool:
    """Check if a Sentinel-1 Burst product qualifies for processing."""
    burst_id = product.properties['burst']['fullBurstID']
    if burst_id not in SENTINEL1_BURSTS_TO_PROCESS:
        log.log(log_level, f'{burst_id} disqualifies for processing because it is not from a burst containing land-ice')
        return False

    if (polarization := product.properties['polarization']) not in [asf.constants.VV, asf.constants.HH]:
        log.log(log_level, f'{burst_id} disqualifies for processing because it has a {polarization} polarization')
        return False

    log.log(log_level, f'{burst_id} qualifies for processing')
    return True


def get_frame_stacks(
    reference: ASFProduct,
    *,
    max_pair_separation: int = SENTINEL1_MAX_PAIR_SEPARATION_IN_DAYS,
) -> pd.DataFrame:
    """Find all (if any) bursts for the OPERA frame(s) that the given reference burst is in.

    Args:
        reference: The CMR metadata for a reference Sentinel-1 Burst product
        max_pair_separation: How many days back from a reference scene's acquisition date to start searching for
            secondary scenes

    Returns:
        df: a DataFrame of every burst product in every from for as far back in time as the max pair seperation
    """
    reference_burst_id = reference.properties['burst']['fullBurstID']
    reference_scene = reference.umm['InputGranules'][0].replace('-SLC', '')

    if not check_sentinel1_orbit_exists(scene=reference_scene):
        raise ValueError(f'No orbit file available yet for {reference_scene}.')

    ref_date = datetime.fromisoformat(reference.properties['startTime'])
    start = ref_date - timedelta(days=max_pair_separation, minutes=3)
    end = ref_date + timedelta(minutes=3)
    polarization = reference.properties['sceneName'].split('_')[4]
    frame_ids = BURST_IDS_TO_OPERA_FRAMES[reference_burst_id]

    frame_stacks: list[pd.DataFrame] = []
    for frame_id in frame_ids:
        burst_ids = OPERA_FRAMES_TO_BURST_IDS[str(frame_id)]

        burst_stacks: list[pd.DataFrame] = []
        for burst_id in burst_ids:
            stack = asf.search(fullBurstID=burst_id, start=start, end=end, polarization=polarization)

            if len(stack) == 0:
                raise ValueError(
                    f'No bursts found in {burst_id} stack for the OPERA frame that contains {reference_burst_id}.'
                )

            if not ref_date - timedelta(minutes=3) < datetime.fromisoformat(stack[0].properties['startTime']):
                raise ValueError(
                    f'No reference {burst_id} burst product available for the OPERA frame that contains {reference_burst_id}.'
                )

            if len(stack) < 2:
                raise ValueError(
                    f'No secondary {burst_id} burst products available for the OPERA frame that contains {reference_burst_id}.'
                )

            bf = gpd.GeoDataFrame.from_features(stack.geojson())
            bf['InputGranules'] = [s.umm['InputGranules'] for s in stack]

            burst_stacks.append(bf)

        all_burst_stacks: pd.DataFrame = pd.concat(burst_stacks)
        all_burst_stacks['frame_id'] = frame_id
        frame_stacks.append(all_burst_stacks)

    df: pd.DataFrame = pd.concat(frame_stacks)
    df['startTime'] = pd.to_datetime(df['startTime'])
    df['fullBurstID'] = df.burst.apply(lambda x: x['fullBurstID'])

    return df


def frame_qualifies_for_sentinel1_processing(frame: pd.DataFrame, frame_id: int) -> bool:
    """Check if an OPERA frame qualifies for processing."""
    expected_burst_ids = set(OPERA_FRAMES_TO_BURST_IDS[str(frame_id)])
    frame_burst_ids = set(frame.fullBurstID)
    if not frame_burst_ids.issubset(expected_burst_ids):
        log.debug(
            f'Burst IDs in OPERA frame {frame_id} not in expected burst IDs: {frame_burst_ids - expected_burst_ids}'
        )
        return False

    if len(frame) < 5:
        log.debug(f'Not enough Burst IDs in OPERA frame {frame_id}: {frame}')
        return False

    log.debug(f'Frame {frame_id} qualifies for processing.')
    return True


def get_sentinel1_pairs_for_reference_scene(
    reference: ASFProduct,
    *,
    max_pair_separation: int = SENTINEL1_MAX_PAIR_SEPARATION_IN_DAYS,
) -> gpd.GeoDataFrame:
    """Generate potential ITS_LIVE velocity pairs for a given Sentinel-1 scene.

    Args:
        reference: The CMR metadata for a reference Sentinel-1 Burst product
        max_pair_separation: How many days back from a reference scene's acquisition date to start searching for
            secondary scenes

    Returns:
        DataFrame of pairs, which includes the burst scenes in the reference and secondary frames, and a name for each pair
    """
    df = get_frame_stacks(reference, max_pair_separation=max_pair_separation)

    pair_data = []
    for frame in df.frame_id.unique():
        frames = list(df.loc[df.frame_id == frame].groupby(pd.Grouper(key='startTime', freq='D', sort=True)))
        # pandas sorts earliest to latest
        _, ref_products = frames[-1]
        ref_date = ref_products.startTime.min()
        ref_input_granules = tuple(
            sorted({granule.removesuffix('-SLC') for granule in chain.from_iterable(ref_products.InputGranules)})
        )
        ref_geometry = to_wkt(ref_products.geometry.union_all().simplify(0.001), rounding_precision=4)

        assert frame_qualifies_for_sentinel1_processing(ref_products, frame_id=frame)

        for sec_id, sec_products in frames[:-1]:
            if frame_qualifies_for_sentinel1_processing(sec_products, frame_id=frame):
                sec_input_granules = tuple(
                    sorted(
                        {granule.removesuffix('-SLC') for granule in chain.from_iterable(sec_products.InputGranules)}
                    )
                )
                pair_data.append(
                    (
                        ref_input_granules,
                        ref_date,
                        sec_input_granules,
                        ref_geometry,
                        f'OPERA_{frame}_{ref_date.isoformat()}',
                    )
                )

        log.debug(f'Found {len(pair_data)} pairs for {reference.properties["burst"]["fullBurstID"]}')
        if len(pair_data) == 0:
            return gpd.GeoDataFrame(
                {'reference': [], 'reference_acquisition': [], 'secondary': [], 'subset': [], 'job_name': []}
            )

    return gpd.GeoDataFrame(
        pair_data, columns=['reference', 'reference_acquisition', 'secondary', 'subset', 'job_name']
    )

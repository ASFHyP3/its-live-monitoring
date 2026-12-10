"""Functions to support NISAR processing."""

import json
import logging
from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import Literal, cast

import asf_search as asf
import geopandas as gpd
from asf_search.ASFProduct import ASFProduct

import config


log = logging.getLogger('its_live_monitoring')
log.setLevel(config.LOGGING_LEVEL)

NisarPols = Literal['SH', 'SV', 'DH', 'DV', 'CL', 'CR', 'QP', 'NA']

NISAR_TILES_TO_PROCESS = json.loads((Path(__file__).parent / 'data' / 'nisar_tiles_to_process.json').read_text())
NISAR_PRODUCTS_TO_PROCESS = ['RSLC']
NISAR_POLS_TO_PROCESS = ['SH', 'SV', 'DH', 'DV', 'QP']
NISAR_SEARCH_MATURITIES: Sequence[Literal['VALIDATED']] = ['VALIDATED']
NISAR_SEARCH_CONFIGURATIONS: Sequence[Literal['PR']] = ['PR']
NISAR_MIN_PAIR_SEPARATION_IN_DAYS = 5
NISAR_MAX_PAIR_SEPARATION_IN_DAYS = 49
NISAR_CO_POL_CHANNELS = {
    'SH': {'HH'},
    'DH': {'HH'},
    'SV': {'VV'},
    'DV': {'VV'},
    'QP': {'HH', 'VV'},
}


def get_nisar_cmr_item(scene: str) -> ASFProduct:
    """Get the CMR Metadata for a given NISAR granule."""
    results = asf.product_search(scene)

    if len(results) == 0:
        raise ValueError(f'NISAR Burst {scene} could not be found')

    return results[0]


def get_nisar_polarizations_for_frequency(scene_name: str, *, frequency: Literal['A', 'B']) -> NisarPols:
    """Get the polarizations for the primary frequency band (`'A'`) and secondary frequency band (`'B'`).

    Args:
        scene_name: NISAR scene name
        frequency: Character string for the frequency band of interest

    Returns: Two character string describing the polarizations in the selected frequency band
    """
    all_pols = scene_name.split('_')[9]
    pols_by_frequency = {
        'A': all_pols[:2],
        'B': all_pols[2:4],
    }
    return cast(NisarPols, pols_by_frequency[frequency])


def product_qualifies_for_nisar_processing(
    product: ASFProduct, reference_pol: str | None = None, log_level: int = logging.DEBUG
) -> bool:
    """Check if a NISAR product qualifies for processing."""
    scene = product.properties['sceneName']
    instrument = scene.split('_')[1][0]
    tile = '_'.join(scene.split('_')[5:8])
    pols = get_nisar_polarizations_for_frequency(scene, frequency='A')

    if instrument != 'L':
        log.log(
            log_level,
            f'{scene} disqualifies for processing because it was not acquired with the L-band instrument',
        )
        return False

    if product.properties['processingLevel'] not in NISAR_PRODUCTS_TO_PROCESS:
        log.log(
            log_level,
            f'{scene} disqualifies for processing because it is not a supported product type: {NISAR_PRODUCTS_TO_PROCESS}',
        )
        return False

    if tile not in NISAR_TILES_TO_PROCESS:
        log.log(log_level, f'{scene} disqualifies for processing because it is not from a tile containing land-ice')
        return False

    if pols not in NISAR_POLS_TO_PROCESS:
        log.log(log_level, f'{scene} disqualifies for processing because it has the wrong polarization')
        return False

    ref_co_pols = NISAR_CO_POL_CHANNELS[reference_pol]
    sec_co_pols = NISAR_CO_POL_CHANNELS[pols]
    if reference_pol and ref_co_pols != sec_co_pols:
        ref_quadpol_check = reference_pol == 'QP' and sec_co_pols in ref_co_pols
        sec_quadpol_check = pols == 'QP' and ref_co_pols in sec_co_pols
        if not ref_quadpol_check and not sec_quadpol_check:
            log.log(log_level, f'{scene} disqualifies for processing because it has the wrong polarization')
            return False

    log.log(log_level, f'{scene} qualifies for processing')
    return True


def get_nisar_pairs_for_reference_scene(
    reference: ASFProduct,
    *,
    min_pair_separation: int = NISAR_MIN_PAIR_SEPARATION_IN_DAYS,
    max_pair_separation: int = NISAR_MAX_PAIR_SEPARATION_IN_DAYS,
) -> gpd.GeoDataFrame:
    """Generate potential ITS_LIVE velocity pairs for a given NISAR scene.

    Args:
        reference: The CMR metadata for a reference NISAR scene
        min_pair_separation: How many days back from a reference scene's acquisition date to stop searching for
            secondary scenes
        max_pair_separation: How many days back from a reference scene's acquisition date to start searching for
            secondary scenes

    Returns:
        A DataFrame with all potential pairs for a NISAR reference scene.
    """
    ref_name = reference.properties['sceneName']
    ref_date = datetime.fromisoformat(reference.properties['startTime'])

    start = ref_date - timedelta(days=max_pair_separation)
    end = ref_date - timedelta(days=min_pair_separation, seconds=1)

    stack = asf.search(
        dataset='NISAR-SCIENCE-PRODUCTS',
        processingLevel=reference.properties['processingLevel'],
        dataMaturity=NISAR_SEARCH_MATURITIES,
        productionConfiguration=NISAR_SEARCH_CONFIGURATIONS,
        relativeOrbit=reference.properties['pathNumber'],
        frame=reference.properties['frameNumber'],
        start=start,
        end=end,
    )

    tile = '_'.join(ref_name.split('_')[5:8])
    if len(stack) == 0:
        raise ValueError(f'No NISAR scenes found in {tile} stack.')

    pols = get_nisar_polarizations_for_frequency(ref_name, frequency='A')

    secondaries = [product for product in stack if product_qualifies_for_nisar_processing(product, reference_pol=pols)]
    log.debug(f'Found {len(secondaries)} secondary scenes for {ref_name}')
    if len(secondaries) == 0:
        return gpd.GeoDataFrame(
            {'reference': [], 'reference_acquisition': [], 'secondary': [], 'subset': [], 'job_name': []}
        )

    pair_data = []
    for secondary in secondaries:
        pair_data.append(
            (
                (ref_name,),
                ref_date,
                (secondary.properties['sceneName'],),
                None,
                ref_name,
            )
        )

    return gpd.GeoDataFrame(
        pair_data, columns=['reference', 'reference_acquisition', 'secondary', 'subset', 'job_name']
    )

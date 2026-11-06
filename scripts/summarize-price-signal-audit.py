#!/usr/bin/env python3
"""Collect the local two-day experiment's verified artifacts and measurements."""
import hashlib
import json
from pathlib import Path
import statistics


def read(path):
    return json.loads(path.read_text())


def write(path, value):
    path.write_text(json.dumps(value, indent=2)+"\n")


def main():
    source = Path('data/price-signals')
    dest = Path('audits/price-signals')
    manifest = read(source/'work/manifest.json')
    metadata = read(source/'source-metadata.json')
    extract = read(source/'extract-measurement.json')
    index = read(source/'index-tuned-measurement.json')
    built = read(source/'work/filtered-tuned-build.json')
    witnesses = read(source/'work/filtered-source-check.json')
    runs = [read(source/f'query-tuned-run{i}.json') for i in range(1, 6)]
    results = [read(source/f'query-tuned-run{i}.stdout.log') for i in range(1, 6)]
    assert all(r['exit_code'] == 0 for r in [extract,index,*runs])
    assert built['integrity'] == 'ok' and witnesses['failures'] == 0
    assert all(r['failures'] == 0 and r['matched_series'] == results[0]['matched_series'] for r in results)
    assert read(dest/'index-equivalence.json')['identical_contents']
    dataset = {k:v for k,v in manifest.items() if k not in ('series','revisions','source')}
    dataset['series_count'] = len(manifest['series'])
    dataset['hours'] = [{'name':h[1], 'rows':h[2], 'compressed_bytes':h[4]} for h in metadata['hours']]
    dataset['target_rows_excluding_context'] = sum(h[2] for h in metadata['hours'][1:])
    dataset['scope'] = 'Pump.fun/PumpSwap, SOL, positive normalized amounts, minimum 0.001 SOL'
    write(dest/'dataset.json', dataset)
    write(dest/'build.json', built)
    write(dest/'source-verification.json', witnesses)
    write(dest/'prefilter.json', read(source/'prefilter.json'))
    write(dest/'resources-extract.json', extract)
    write(dest/'resources-index.json', index)
    for i,(r,result) in enumerate(zip(runs,results),1):
        write(dest/f'resources-query-{i}.json', r)
        write(dest/f'query-{i}.json', result)
    timings = [r['seconds'] for r in results]
    queries = {'runs':5, 'factor':11, 'duration_seconds':15, 'mode':'both',
               'candidates':results[0]['candidates'], 'matches':results[0]['matches'],
               'median_seconds':statistics.median(timings), 'range_seconds':[min(timings),max(timings)],
               'median_source_load_seconds':statistics.median(r['source_load_seconds'] for r in results),
               'median_matching_seconds':statistics.median(r['matching_seconds'] for r in results),
               'median_prefilter_seconds':statistics.median(r['prefilter_seconds'] for r in results),
               'median_catalog_seconds':statistics.median(r['catalog_seconds'] for r in results),
               'source_bytes_read':results[0]['source_bytes_read'], 'source_blocks_read':results[0]['source_blocks_read'],
               'decoded_rows':results[0]['decoded_rows'], 'selected_operations':results[0]['selected_operations'],
               'peak_rss_bytes':max(r['peak_rss_bytes'] for r in runs),
               'median_cpu_seconds':statistics.median(r['user_seconds']+r['system_seconds'] for r in runs),
               'identical_results':True, 'failures':0}
    hashes = {str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in (
        Path('examples/price_signal_audit.rs'), Path('scripts/measure-price-signals.py'),
        Path('target/release/examples/price_signal_audit'))}
    summary = {'dataset':{k:v for k,v in dataset.items() if k!='hours'}, 'index':built,
               'extract':{k:v for k,v in extract.items() if k!='samples'},
               'index_resources':{k:v for k,v in index.items() if k!='samples'},
               'query':queries, 'source_verification':witnesses, 'sha256':hashes,
               'limitations':['Construction and extraction: one measured run each; warm/cold filesystem cache uncontrolled.',
                              'Source normalization skips mean no chain-wide exhaustiveness guarantee.',
                              'Only SOL and integer factors 2..11; minimum 0.001 SOL is experimental.',
                              'No three-month run or production load test; batch exceeds budget by failing explicitly.']}
    write(dest/'summary.json',summary)
    print(json.dumps({'index_bytes':built['index_bytes'], 'extract_peak_rss':extract['peak_rss_bytes'], 'query':queries},indent=2))


if __name__ == '__main__':
    main()

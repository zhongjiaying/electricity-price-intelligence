"""Execute the actual notebook kernel on the Dataproc driver and archive outputs.

No sampling or source mutation. A cloud success marker follows output validation,
immutable uploads and a byte-for-byte hash check of the downloaded ZIP.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import zipfile


def sha(data):
    return hashlib.sha256(data).hexdigest()


def upload_tree(root, cloud_uri):
    from google.cloud import storage
    bucket_name, _, prefix = cloud_uri[5:].partition('/')
    bucket = storage.Client().bucket(bucket_name)
    for path in sorted(root.iterdir()):
        if path.is_file():
            blob = bucket.blob(prefix.rstrip('/') + '/' + path.name)
            blob.upload_from_filename(str(path), if_generation_match=0)
    bundle = root/'eda-results.zip'
    restored = bucket.blob(prefix.rstrip('/')+'/eda-results.zip').download_as_bytes()
    assert sha(restored) == sha(bundle.read_bytes()), 'Cloud ZIP hash mismatch'
    return {'cloud_output_root':cloud_uri,'bundle_sha256':sha(restored),'cloud_readback_verified':True}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--notebook',required=True)
    p.add_argument('--work-dir',required=True)
    p.add_argument('--cloud-output-root')
    p.add_argument('--allow-partial-test',action='store_true')
    a=p.parse_args()
    if a.cloud_output_root and (not a.cloud_output_root.startswith('gs://') or a.allow_partial_test):
        p.error('Cloud execution requires gs:// output and strict full-year validation')
    work=Path(a.work_dir).resolve()
    work.mkdir(parents=True,exist_ok=False)
    exports=work/'exports'
    notebook_path=Path(a.notebook).resolve()
    source=notebook_path.read_bytes()
    from nbclient import NotebookClient
    import nbformat
    from nbconvert import HTMLExporter
    kernels=work/'jupyter/kernels/epi-eda-python'
    kernels.mkdir(parents=True)
    (kernels/'kernel.json').write_text(json.dumps({'argv':[sys.executable,'-m','ipykernel_launcher','-f','{connection_file}'],
        'display_name':'EDA Python','language':'python'}))
    os.environ['JUPYTER_PATH']=str(work/'jupyter')+os.pathsep+os.environ.get('JUPYTER_PATH','')
    os.environ['EDA_OUTPUT_DIR']=str(exports)
    os.environ['EDA_STRICT_COVERAGE']='false' if a.allow_partial_test else 'true'
    if not a.allow_partial_test:
        os.environ['EDA_YEAR']='2025'
        os.environ['EDA_EVENT_DATE']='2025-04-25'
    os.environ['MPLCONFIGDIR']=str(work/'mpl')
    nb=nbformat.reads(source.decode(),as_version=4)
    started=datetime.now(timezone.utc).isoformat()
    print('EDA_NOTEBOOK_START '+json.dumps({'source_sha256':sha(source),'started_utc':started}),flush=True)
    client=NotebookClient(nb,timeout=1200,startup_timeout=180,kernel_name='epi-eda-python',
        allow_errors=False,resources={'metadata':{'path':str(work)}})
    # A failed execution leaves its notebook in the unique local directory.
    try:
        client.execute()
    finally:
        nbformat.write(nb,str(work/'executed.ipynb'))
    quality=json.loads((exports/'quality_checks.json').read_text())
    manifest=json.loads((exports/'manifest.json').read_text())
    code_cells=[c for c in nb.cells if c.cell_type=='code']
    assert all(c.execution_count is not None for c in code_cells)
    assert not any(o.output_type=='error' for c in code_cells for o in c.get('outputs',[]))
    png_count=len(list(exports.glob('*.png')))
    pdf_count=len(list(exports.glob('*.pdf')))
    inline_images=sum('image/png' in o.get('data',{}) for c in code_cells for o in c.get('outputs',[]))
    assert png_count==pdf_count==8 and inline_images>=8
    assert manifest['histogram_observations']==manifest['quantile_observations']==quality['canonical_rows']
    assert manifest['sampling_used'] is False
    if not a.allow_partial_test:
        assert quality['passed'] and quality['canonical_rows']==630720
        assert manifest['spark_master']=='yarn' if a.cloud_output_root else True
    html,_=HTMLExporter().from_notebook_node(nb)
    (exports/'executed_notebook.html').write_text(html)
    nbformat.write(nb,str(exports/'executed_notebook.ipynb'))
    report={'status':'passed','started_utc':started,'completed_utc':datetime.now(timezone.utc).isoformat(),
        'notebook_source_sha256':sha(source),'validation_scope':'local partial test' if a.allow_partial_test else 'full-year',
        'code_cells_executed':len(code_cells),'inline_chart_outputs':inline_images,'png_files':png_count,'pdf_files':pdf_count,
        'quality':quality,'manifest':manifest,
        'files':{f.name:{'bytes':f.stat().st_size,'sha256':sha(f.read_bytes())} for f in sorted(exports.iterdir()) if f.is_file()}}
    (exports/'execution_report.json').write_text(json.dumps(report,indent=2)+'\n')
    with zipfile.ZipFile(exports/'eda-results.zip','x',zipfile.ZIP_DEFLATED) as z:
        for path in sorted(exports.iterdir()):
            if path.is_file() and path.name!='eda-results.zip':z.write(path,path.name)
    if a.cloud_output_root:
        upload=upload_tree(exports,a.cloud_output_root)
        from google.cloud import storage
        bucket,_,prefix=a.cloud_output_root[5:].partition('/')
        success={**upload,'status':'passed','application_id':manifest['application_id'],'quality':quality,
                 'notebook_source_sha256':sha(source),'completed_utc':datetime.now(timezone.utc).isoformat()}
        storage.Client().bucket(bucket).blob(prefix.rstrip('/')+'/RUN_SUCCESS.json').upload_from_string(
            json.dumps(success,indent=2),content_type='application/json',if_generation_match=0)
        print('EDA_CLOUD_SUCCESS '+json.dumps(success),flush=True)
    else:
        print('EDA_LOCAL_TEST_SUCCESS '+json.dumps({'rows':quality['canonical_rows'],'figures':png_count,'inline_outputs':inline_images}),flush=True)


if __name__=='__main__':main()

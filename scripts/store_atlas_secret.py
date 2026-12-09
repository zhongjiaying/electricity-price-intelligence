#!/usr/bin/env python3
"""User-run hidden prompt: store the existing Atlas password in Secret Manager.

Creates no database credential. Only the resulting managed secret version name
is printed. Never place the password in shell arguments, files or chat.
"""
import getpass,json,subprocess,sys,urllib.request,urllib.parse,base64
PROJECT='project-863ccb0d-0f9d-4556-819'
HOST='electricity-price.inlsmxm.mongodb.net'
SECRET='epi-atlas-live-uri'

def main():
    password=getpass.getpass('Existing Atlas epi_publisher password (hidden; save to Secret Manager): ')
    if not password:raise ValueError('Empty password')
    uri='mongodb+srv://epi_publisher:'+urllib.parse.quote_plus(password)+'@'+HOST+'/?retryWrites=true&w=majority'
    del password
    token=subprocess.check_output(['gcloud','auth','print-access-token'],text=True).strip()
    body=json.dumps({'payload':{'data':base64.b64encode(uri.encode()).decode()}}).encode()
    request=urllib.request.Request('https://secretmanager.googleapis.com/v1/projects/'+PROJECT+'/secrets/'+SECRET+':addVersion',
                                  data=body,headers={'Authorization':'Bearer '+token,'Content-Type':'application/json'})
    with urllib.request.urlopen(request,timeout=30) as response:
        result=json.load(response)
    print('SECRET_VERSION_CREATED',result['name'])

if __name__=='__main__':
    try:main()
    except Exception as exc:
        print('SECRET_SETUP_FAILED '+type(exc).__name__,file=sys.stderr);sys.exit(1)

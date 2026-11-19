"""Caso sintético: Firebase -> publicación de prueba -> Reportes local -> panel.

No reemplaza al productor de eventos. Publica solo en reportes.eventos del broker
local; no toca usuarios/grupos reales ni envía notificaciones. Reejecutar conserva
los timestamps y cuerpos originales, por lo que Reportes deduplica por SHA-256.
"""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sys
import time
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
API = ROOT / 'APIAdmin/FastApi/service'
ETL = ROOT / 'ETL_Admin/Analitycs/service'
sys.path.insert(0, str(API))
from dotenv import dotenv_values, load_dotenv
load_dotenv(API / '.env')
import firebase_admin
from firebase_admin import credentials, firestore
import psycopg
import requests
from app.config import settings
from app.cache.analytics_cache import invalidate_pattern
from app.core.security import issue_session_token

CASE_ID = 'procas_reportes_demo_20261119'
COLLECTION = 'reportes_demo_cases'
TZ = ZoneInfo('America/Argentina/Buenos_Aires')


def build_case(now):
    common = {'isSynthetic': True, 'demoCaseId': CASE_ID, 'source': 'manual_reports_demo'}
    user, group, challenge = 'demo-estudiante-reportes', 'demo-grupo-estudio', 'demo-estudiar-25-minutos'
    events = [
        {**common, 'eventType': 'streak_broken', 'userId': user, 'previousStreak': 7, 'currentStreak': 0,
         'timestamp': (now-timedelta(hours=2)).isoformat(), 'description': 'El estudiante demo perdió una racha de 7 días.'},
        {**common, 'eventType': 'challenge_started', 'groupId': group, 'challengeId': challenge,
         'timestamp': (now-timedelta(minutes=30)).isoformat(), 'description': 'El grupo demo inició un desafío de estudio de 25 minutos.'},
        {**common, 'eventType': 'challenge_ended', 'groupId': group, 'challengeId': challenge,
         'timestamp': (now-timedelta(minutes=5)).isoformat(), 'description': 'Terminó el desafío del grupo; no acredita finalización individual.'},
    ]
    messages = []
    for event in events:
        body = json.dumps(event, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
        event_id = hashlib.sha256((event['eventType']+'\n'+body).encode()).hexdigest()
        messages.append({'eventId': event_id, 'payload': event, 'body': body})
    return {'schemaVersion': 1, 'isSynthetic': True, 'caseId': CASE_ID,
            'title': 'DEMO · Grupo de estudio retoma la rutina',
            'description': 'Una racha perdida, un desafío iniciado y uno finalizado. Caso de prueba, no actividad real.',
            'createdAt': now, 'userId': user, 'groupId': group, 'challengeId': challenge,
            'expected': {'totalEvents': 3, 'users': 1, 'groups': 1},
            'delivery': 'Firebase demo case -> local reportes.eventos -> Modulo-Reportes -> PostgreSQL -> panel',
            'messages': messages}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--project')
    args = parser.parse_args()
    env = dotenv_values(ETL / '.env')
    cred_path = Path(env.get('FIREBASE_CREDENTIALS_PATH') or './firebaseAccount.json')
    if not cred_path.is_absolute(): cred_path = ETL / cred_path
    credential = credentials.Certificate(str(cred_path))
    if not args.apply:
        print(json.dumps({'mode':'dry-run','project':credential.project_id,'case':f'{COLLECTION}/{CASE_ID}',
                          'expected':{'events':3,'users':1,'groups':1},'queue':'local reportes.eventos'},ensure_ascii=False))
        return
    if args.project != credential.project_id:
        parser.error('--apply requiere --project igual al proyecto de la credencial; no se escribió nada')
    # Verificar los servicios locales antes de crear el caso remoto.
    broker = requests.Session()
    broker.trust_env = False
    broker.auth = ('guest','guest')
    base = 'http://127.0.0.1:15672/api'
    queue = broker.get(base+'/queues/%2F/reportes.eventos', timeout=10)
    queue.raise_for_status()
    if queue.json()['consumers'] < 1:
        raise RuntimeError('Reportes no tiene consumidor local activo; no se escribió nada')
    with psycopg.connect(settings.postgres_dsn,connect_timeout=5) as conn:
        assert conn.execute("SELECT to_regclass('ingesta.fact_events')").fetchone()[0], 'Falta tabla de Reportes'
    firebase_admin.initialize_app(credential)
    db = firestore.client()
    ref = db.collection(COLLECTION).document(CASE_ID)
    snapshot = ref.get(timeout=15)
    if snapshot.exists:
        case = snapshot.to_dict()
        if case.get('isSynthetic') is not True or case.get('caseId') != CASE_ID or case.get('schemaVersion') != 1:
            raise RuntimeError('El documento existente no corresponde a este caso demo; no se sobrescribió')
    else:
        case = build_case(datetime.now(timezone.utc).replace(microsecond=0))
        batch = db.batch()
        batch.create(ref, case)
        for msg in case['messages']:
            batch.create(ref.collection('events').document(msg['eventId']),
                         {'isSynthetic':True,'eventId':msg['eventId'],**msg['payload']})
        batch.commit(timeout=20)
    # Leer de Firebase antes de publicar: esta es la fuente persistente del caso.
    case = ref.get(timeout=15).to_dict()
    ids = []
    for msg in case['messages']:
        expected = hashlib.sha256((msg['payload']['eventType']+'\n'+msg['body']).encode()).hexdigest()
        if expected != msg['eventId']: raise RuntimeError('Caso alterado: hash inválido; se detuvo la publicación')
        response = broker.post(base+'/exchanges/%2F/amq.default/publish', json={
            'properties':{'delivery_mode':2,'content_type':'application/json','message_id':msg['eventId']},
            'routing_key':'reportes.eventos','payload':msg['body'],'payload_encoding':'string'}, timeout=10)
        response.raise_for_status()
        if response.json().get('routed') is not True: raise RuntimeError('El broker no enrutó el mensaje')
        ids.append(msg['eventId'])
    # Solo Reportes inserta en PostgreSQL. Esperar confirmación del consumidor.
    deadline = time.monotonic()+20
    while True:
        with psycopg.connect(settings.postgres_dsn,connect_timeout=5) as conn:
            rows = conn.execute('SELECT event_id,event_type FROM ingesta.fact_events WHERE event_id = ANY(%s)',(ids,)).fetchall()
        if len(rows)==3: break
        if time.monotonic()>deadline: raise RuntimeError('Caso guardado en Firebase, pero Reportes no confirmó los 3 eventos; se puede reejecutar sin duplicar')
        time.sleep(.3)
    invalidate_pattern('admin:analytics:events:*')
    token,_ = issue_session_token(settings.admin_username,TZ)
    local_api = requests.Session()
    local_api.trust_env = False
    response = local_api.get('http://127.0.0.1:8000/api/admin/analytics/events/summary?days=7',
                            headers={'Authorization':'Bearer '+token,'X-Client-Timezone':TZ.key},timeout=10)
    response.raise_for_status()
    data = response.json()
    recent_ids = {row['event_id'] for row in data['recent']}
    if not set(ids).issubset(recent_ids): raise RuntimeError('Reportes confirmó los eventos pero no aparecen en los últimos eventos de la API')
    ref.update({'localDeliveryVerifiedAt':firestore.SERVER_TIMESTAMP,'localVerifiedEventIds':ids},timeout=15)
    print(json.dumps({'project':db.project,'firebaseCase':ref.path,'verifiedEvents':len(rows),
                      'panelSummary':{'events':data['total_events'],'users':data['users'],'groups':data['groups'],'byType':data['by_type']},
                      'panel':'http://127.0.0.1:5173','synthetic':True},ensure_ascii=False,indent=2))

if __name__=='__main__': main()

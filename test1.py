import requests, json, time
from datetime import datetime

def log_state(msg):
    r = requests.get('http://localhost:3000/api/v1/_test/failover-state')
    state = r.json()
    print(f'{datetime.now().isoformat()[:19]}Z {msg}: state={state["current"]}')

print('=== TEST 1: Outage on/off cycle ===')
log_state('Initial')
r = requests.post('http://localhost:3000/api/v1/_test/simulate-outage', json={'on': True})
print(f'{datetime.now().isoformat()[:19]}Z Outage ON: {r.json()}')
log_state('After outage ON')

# Wait 45 seconds with outage ON
time.sleep(45)
log_state('After 45s outage on')

r = requests.post('http://localhost:3000/api/v1/_test/simulate-outage', json={'on': False})
print(f'{datetime.now().isoformat()[:19]}Z Outage OFF: {r.json()}')

off_time = time.time()
reached_primary = False
for i in range(20):
    time.sleep(5)
    r = requests.get('http://localhost:3000/api/v1/_test/failover-state')
    state = r.json()
    elapsed = round(time.time() - off_time)
    print(f'+{elapsed}s: {state["current"]}')
    if state['current'] == 'PRIMARY_OK' and elapsed > 5:
        print(f'Test 1 RESULT: PRIMARY_OK reached in {elapsed}s after outage off')
        reached_primary = True
        break

if not reached_primary:
    print('Test 1 RESULT: PRIMARY_OK not reached within timeout')
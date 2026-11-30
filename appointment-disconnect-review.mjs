// Local transport regression: the AI session closing must not end the phone call.
import assert from 'node:assert/strict';
import { EventEmitter, once } from 'node:events';
import { WebSocketServer } from 'ws';
import { handleAppointmentStream } from './appointments.js';

process.env.CADENCE_API_BASE_URL = 'https://review.example.test';
process.env.APPOINTMENT_BRIDGE_SECRET = 'review-only';
process.env.ELEVENLABS_API_KEY = 'review-only';
const server = new WebSocketServer({ port: 0, host: '127.0.0.1' });
await once(server, 'listening');
const connected = once(server, 'connection');
let saveFailure;
const failureSaved = new Promise(resolve => { saveFailure = resolve; });
globalThis.fetch = async (url, options = {}) => {
  if (url.includes('/metadata?')) return { ok: true, json: async () => ({ agent_id: 'review' }) };
  if (url.includes('/get_signed_url?')) return { ok: true, json: async () => ({ signed_url: `ws://127.0.0.1:${server.address().port}` }) };
  assert(url.endsWith('/artifacts'));
  const body = JSON.parse(options.body);
  if (body.failure_code) saveFailure(body);
  return { ok: true, json: async () => ({ ok: true }) };
};
const twilio = new EventEmitter();
twilio.readyState = 1;
twilio.close = () => { twilio.readyState = 3; twilio.emit('close'); };
twilio.send = () => {};
let heardPatient = false;
handleAppointmentStream(twilio, {
  forwardToListeners(_id, _payload, track) { heardPatient ||= track === 'inbound'; },
  broadcastToListeners() {},
});
const timeout = setTimeout(() => { throw new Error('Disconnect regression timed out'); }, 5000);
try {
  twilio.emit('message', JSON.stringify({ event: 'start', start: { streamSid: 'review', customParameters: { callId: '1', token: 'review' } } }));
  const [agent] = await connected;
  agent.close();
  assert.equal((await failureSaved).failure_code, 'agent_connection_failed');
  assert.equal(twilio.readyState, 1, 'AI disconnect must leave the phone call open for operator takeover');
  twilio.emit('message', JSON.stringify({ event: 'media', media: { payload: 'AA==' } }));
  assert(heardPatient, 'Live monitor must still receive the patient');
  twilio.close();
  assert.equal(twilio.readyState, 3, 'Patient/operator termination still closes the stream');
  console.log('PASS: AI disconnect preserves the phone call and patient monitoring; patient/operator hangup still finishes.');
} finally {
  clearTimeout(timeout);
  twilio.close();
  await new Promise(resolve => server.close(resolve));
}

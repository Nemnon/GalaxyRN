/**
 * @format
 * Regression tests for the background fetch fix.
 *
 * In background (or PiP) React Native pauses JS timers. The original
 * whatwg-fetch resolved and rejected its promise inside setTimeout(..., 0),
 * so a fetch that finished while the app was in background hung until the
 * app came back to foreground. The patched fetch must finish from the XHR
 * event alone, without any JS timer.
 */

const { fetch } = require('whatwg-fetch');

class FakeXHR {
  constructor() {
    this.headers = {};
    this.responseType = '';
    this.readyState = 0;
    this.status = 0;
    this.statusText = '';
    this.response = '';
    this.responseURL = '';
  }
  open(method, url) {
    this.method = method;
    this.url = url;
  }
  setRequestHeader(name, value) {
    this.headers[name] = value;
  }
  getAllResponseHeaders() {
    return 'content-type: application/json\r\n';
  }
  abort() {
    this.onabort && this.onabort();
  }
  send() {
    FakeXHR.behavior(this);
  }
}

FakeXHR.behavior = () => {};

let timeoutSpy;

beforeEach(() => {
  jest.useFakeTimers();
  timeoutSpy = jest.spyOn(global, 'setTimeout');
  FakeXHR.behavior = () => {};
  global.XMLHttpRequest = FakeXHR;
});

afterEach(() => {
  timeoutSpy.mockRestore();
  jest.useRealTimers();
  delete global.XMLHttpRequest;
});

describe('fetch in background', () => {
  it('resolves without any JS timer when the response arrives', async () => {
    FakeXHR.behavior = xhr => {
      xhr.status = 200;
      xhr.statusText = 'OK';
      xhr.response = '{"server":"str1"}';
      xhr.responseURL = 'https://example.test/server';
      xhr.onload();
    };

    // Fake timers are on and never advanced: any setTimeout(..., 0) would hang.
    const response = await fetch('https://example.test/server', {
      method: 'POST',
      headers: { Authorization: 'Bearer token' },
      body: JSON.stringify({ room: 1 }),
    });

    expect(response.ok).toBe(true);
    expect(response.status).toBe(200);
    await expect(response.json()).resolves.toEqual({ server: 'str1' });
    expect(timeoutSpy).not.toHaveBeenCalled();
  });

  it('rejects without any JS timer on a network error', async () => {
    FakeXHR.behavior = xhr => xhr.onerror();

    await expect(fetch('https://example.test/server')).rejects.toThrow(
      'Network request failed'
    );
    expect(timeoutSpy).not.toHaveBeenCalled();
  });

  it('rejects without any JS timer on a timeout', async () => {
    FakeXHR.behavior = xhr => xhr.ontimeout();

    await expect(fetch('https://example.test/server')).rejects.toThrow(
      'Network request timed out'
    );
    expect(timeoutSpy).not.toHaveBeenCalled();
  });

  it('rejects without any JS timer on abort', async () => {
    FakeXHR.behavior = xhr => xhr.onabort();

    await expect(fetch('https://example.test/server')).rejects.toThrow(
      'Aborted'
    );
    expect(timeoutSpy).not.toHaveBeenCalled();
  });
});

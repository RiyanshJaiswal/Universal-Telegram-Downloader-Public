const fs = require('fs');
const vm = require('vm');
const crypto = require('crypto');

const script = fs.readFileSync(0, 'utf8');
let rawHashInput = '';

const probeUserAgent = 'UniversalTelegramDownloader-Gofile';
const probeLanguage = 'en-US';
const probeToken = 'UniversalTelegramDownloaderToken';

const navigator = {
  userAgent: probeUserAgent,
  language: probeLanguage,
};

const sha256 = (input) => {
  rawHashInput = String(input);
  return '0'.repeat(64);
};

const context = vm.createContext({
  appdata: {},
  navigator,
  console: {log() {}, warn() {}, error() {}},
  crypto: {subtle: crypto.webcrypto.subtle},
  sha256,
  _sha256: sha256,
  window: {
    crypto: {subtle: crypto.webcrypto.subtle},
    navigator,
    location: {hostname: 'gofile.io', search: ''},
  },
  URLSearchParams,
  TextEncoder,
  TextDecoder,
  Date,
  Math,
  setTimeout,
  clearTimeout,
});

try {
  vm.runInContext(script, context, {timeout: 2500});
  if (typeof context.generateWT !== 'function') {
    throw new Error('generateWT function not found');
  }

  // The GoFile script ultimately hashes the exact WT input. Replacing the
  // hash helper lets us capture that input without needing the site secret.
  context._sha256 = sha256;
  context.sha256 = sha256;
  vm.runInContext(`generateWT(${JSON.stringify(probeToken)})`, context, {timeout: 2500});

  const prefix = `${probeUserAgent}::${probeLanguage}::${probeToken}::`;
  if (!rawHashInput.startsWith(prefix)) {
    throw new Error('Unsupported GoFile WT format');
  }

  const secret = rawHashInput.slice(prefix.length).split('::').slice(1).join('::').trim();
  if (!secret) {
    throw new Error('GoFile WT secret not found');
  }
  process.stdout.write(secret);
} catch (err) {
  process.stderr.write(String(err && err.message ? err.message : err));
  process.exit(1);
}

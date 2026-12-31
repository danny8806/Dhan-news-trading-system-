// Test the actual browser formatter, without a browser or network.
const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
const source = fs.readFileSync(path.join(__dirname, '..', 'static', 'app.js'), 'utf8');
const start = source.indexOf('function formatPrice(value) {');
const end = source.indexOf('\nfunction formatPercent', start);
const formatPrice = new Function(source.slice(start, end) + '\nreturn formatPrice;')();
const cases = [
  ['1.99626', '1.99626'], ['1.992445', '1.992445'],
  ['0.0099813', '0.0099813'], ['0.000000123456789123', '0.000000123456789123'],
  ['123456789.987654321', '12,34,56,789.987654321'], ['1E-12', '0.000000000001'],
  ['2', '2.00'], ['-0.1256789', '-0.1256789'],
  [null, '—'], ['Infinity', '—'], ['<script>', '—']
];
for (const [input, expected] of cases) assert.equal(formatPrice(input), expected);
console.log(`${cases.length} exact-price UI formatting checks passed`);

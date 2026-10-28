// Records one effect in the ledger from a Node process, after an optional delay.
//
//   node fx-record.ts <url> <effect> [phase] [--delay <ms>]

import { recordEffect } from '../ledger.ts';

const [url, effect, phase] = process.argv.slice(2).filter((arg, i, all) => arg !== '--delay' && all[i - 1] !== '--delay');
if (url === undefined || effect === undefined) {
  console.error('usage: node fx-record.ts <url> <effect> [phase] [--delay <ms>]');
  process.exit(64);
}
const at = process.argv.indexOf('--delay');
if (at >= 0) await new Promise((resolve) => setTimeout(resolve, Number(process.argv[at + 1])));
const id = await recordEffect(url, effect, phase === undefined ? {} : { phase });
console.log(`recorded ${effect} as fx ${id}`);

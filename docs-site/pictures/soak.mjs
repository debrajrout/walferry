// Turns the output of lab/check/soak.py into the data of its picture: node pictures/soak.mjs OUTPUT-FILE
import { readFileSync, writeFileSync } from 'node:fs';
const all = readFileSync(process.argv[2], 'utf8').trimEnd().split('\n');
const result = JSON.parse(all.at(-1));
writeFileSync(new URL('../src/data/soak.json', import.meta.url), JSON.stringify({ lines: all.slice(0, -1), result }, null, 1) + '\n');

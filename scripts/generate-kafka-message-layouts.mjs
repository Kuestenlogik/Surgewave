#!/usr/bin/env node
// Writes the layouts of the Kafka messages the broker answers with an error response (#288) from Kafka's own message
// definitions, which the conformance tests keep in KafkaSchemas/. Run it after those files were replaced:
//
//   node scripts/generate-kafka-message-layouts.mjs
//
// One line per message ("request|response <api key> <name> <valid versions> <flexible versions>") and one per field,
// indented by its depth: "<name> <type> <versions> <nullable versions> <tag, or -> <default, or ->". A type is Kafka's
// name for it, "struct" for a structure and "[]..." for an array. MessageLayouts.cs reads the file, and
// MessageLayoutsTests holds it to the definitions.
import { readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const source = join(root, 'tests/Kuestenlogik.Surgewave.Protocol.Kafka.Tests/KafkaSchemas');
const target = join(root, 'src/Kuestenlogik.Surgewave.Protocol.Kafka/ErrorResponses/MessageLayouts.txt');

const messages = readdirSync(source)
  .filter(name => name.endsWith('.json'))
  .map(name => JSON.parse(readFileSync(join(source, name), 'utf8').replace(/^\s*\/\/.*$/gm, '')))
  .sort((a, b) => a.apiKey - b.apiKey || a.type.localeCompare(b.type));

const lines = [];
for (const message of messages) {
  lines.push(`${message.type} ${message.apiKey} ${message.name} ${message.validVersions} ${message.flexibleVersions ?? 'none'}`);
  const common = new Map((message.commonStructs ?? []).map(struct => [struct.name, struct.fields]));
  const write = (fields, depth) => {
    for (const field of fields) {
      const array = field.type.startsWith('[]');
      const element = array ? field.type.slice(2) : field.type;
      const children = field.fields ?? common.get(element);
      const type = (array ? '[]' : '') + (children ? 'struct' : element);
      const fallback = field.default === undefined || field.default === '' ? '-' : String(field.default);
      lines.push(`${' '.repeat(depth)}${field.name} ${type} ${field.versions} ${field.nullableVersions ?? 'none'} ${field.tag ?? '-'} ${fallback}`);
      if (children) write(children, depth + 1);
    }
  };
  write(message.fields, 1);
}

writeFileSync(target, lines.join('\n') + '\n');
console.log(`${messages.length} messages, ${lines.length} lines`);

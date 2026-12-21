// Prova veloce: avvia il server, elenca gli strumenti e chiama coverage. `node mcp/smoke.mjs`
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
const client = new Client({ name: 'smoke', version: '1' })
await client.connect(new StdioClientTransport({ command: process.execPath, args: ['node_modules/tsx/dist/cli.mjs', 'mcp/server.ts'] }))
console.log((await client.listTools()).tools.map((t) => t.name).join(', '))
const r = await client.callTool({ name: 'coverage', arguments: {} })
console.log(r.isError ? 'ERRORE: ' : '', r.content[0].text.slice(0, 600))
await client.close()

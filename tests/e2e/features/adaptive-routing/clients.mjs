import assert from 'node:assert/strict'
import { generateText, streamText, tool } from 'ai'
import { createGoogleGenerativeAI } from '@ai-sdk/google'
import { createAnthropic } from '@ai-sdk/anthropic'
import { createOpenAI } from '@ai-sdk/openai'
import { createOpenAICompatible } from '@ai-sdk/openai-compatible'
import { z } from 'zod'

const base = 'http://127.0.0.1:' + Number(process.argv[2])
let requests = 0
const config = {
  apiKey: 'fixture-only',
  async fetch(url, init) {
    assert.equal(new URL(url).origin, base)
    requests++
    return fetch(url, { ...init, redirect: 'error' })
  },
}
const openai = createOpenAI({ ...config, baseURL: base + '/openai/v1' })
const sources = {
  responses: openai.responses,
  chat: openai.chat,
  compatible: createOpenAICompatible({ ...config, name: 'generic', baseURL: base + '/v1' }).chatModel,
  anthropic: createAnthropic({ ...config, baseURL: base + '/anthropic/v1' }),
  google: createGoogleGenerativeAI({ ...config, baseURL: base + '/genai/v1beta' }),
}

async function turn(source, target, stream, history) {
  const name = target + (target === 'perplexity' ? '/sonar' : '/test-model')
  const messages = [{ role: 'user', content: 'decision-17' }]
  if (history) {
    messages.push(
      { role: 'assistant', content: [{ type: 'tool-call', toolCallId: 'call_0', toolName: 'lookup', input: { value: 'arg-17' } }] },
      { role: 'tool', content: [{ type: 'tool-result', toolCallId: 'call_0', toolName: 'lookup', output: { type: 'text', value: 'receipt-17' } }] },
    )
  }
  const opts = {
    maxRetries: 0,
    // With a slash the Google adapter expects a resource name including "models/".
    model: sources[source](source === 'google' ? 'models/' + name : name),
    system: 'policy-17',
    messages,
    headers: { 'x-bf-session-id': 'session-' + source },
    tools: { lookup: tool({ inputSchema: z.object({ value: z.string() }) }) },
    maxOutputTokens: 128,
    abortSignal: AbortSignal.timeout(14000),
    providerOptions: { openai: { store: false, promptCacheKey: 'prefix-17', promptCacheRetention: '24h' } },
  }
  if (!stream) return generateText(opts)
  const reply = streamText(opts)
  let text = ''
  for await (const frame of reply.fullStream) {
    if (frame.type === 'error') throw frame.error
    if (frame.type === 'text-delta') text += frame.text
    if (frame.type === 'finish') return { text, usage: frame.totalUsage, finishReason: frame.finishReason }
  }
  throw new Error('Missing stream finish')
}

for (const source of Object.keys(sources)) {
  for (const target of process.argv.slice(3)) {
    for (const stream of [false, true]) {
      for (const history of [false, true]) {
        const label = JSON.stringify({ source, target, stream, history })
        requests = 0
        const result = await turn(source, target, stream, history)
        assert.equal(result.text, 'continued safely', label)
        assert.equal(result.finishReason, 'stop', label)
        assert.equal(result.usage.inputTokenDetails.cacheReadTokens, 1024, label)
        assert.equal(requests, 1, label)
        console.log(label)
      }
    }
  }
}

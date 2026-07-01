import * as net from 'net';
import * as fs from 'fs';
import * as path from 'path';

// Basic minimalist Bencode encoder for evaluation requests
function encodeBencode(obj: Record<string, any>): Buffer {
  let result = 'd';
  for (const [key, value] of Object.entries(obj).sort(([a], [b]) => a.localeCompare(b))) {
    result += `${key.length}:${key}`;
    if (typeof value === 'string') {
      result += `${Buffer.byteLength(value)}:${value}`;
    } else if (typeof value === 'number') {
      result += `i${value}e`;
    }
  }
  result += 'e';
  return Buffer.from(result, 'utf-8');
}

// Simple Bencode dictionary decoder for reading the immediate response
function decodeBencodeDict(buffer: Buffer): Record<string, any> {
  const str = buffer.toString('utf-8');
  const res: Record<string, any> = {};
  if (!str.startsWith('d')) return res;

  let i = 1;
  while (i < str.length && str[i] !== 'e') {
    // Parse key
    const colonIdx = str.indexOf(':', i);
    if (colonIdx === -1) break;
    const len = parseInt(str.substring(i, colonIdx), 10);
    if (isNaN(len)) break;
    const key = str.substring(colonIdx + 1, colonIdx + 1 + len);
    i = colonIdx + 1 + len;

    // Parse value
    if (str[i] === 'i') {
      const endE = str.indexOf('e', i);
      if (endE === -1) break;
      res[key] = parseInt(str.substring(i + 1, endE), 10);
      i = endE + 1;
    } else if (str[i] === 'l') {
      // Parse list (e.g. status: l4:donee)
      const items: string[] = [];
      let j = i + 1;
      while (j < str.length && str[j] !== 'e') {
        const itemColon = str.indexOf(':', j);
        if (itemColon === -1) break;
        const itemLen = parseInt(str.substring(j, itemColon), 10);
        if (isNaN(itemLen)) break;
        items.push(str.substring(itemColon + 1, itemColon + 1 + itemLen));
        j = itemColon + 1 + itemLen;
      }
      res[key] = items;
      i = j + 1; // skip past closing 'e'
    } else {
      const valColonIdx = str.indexOf(':', i);
      if (valColonIdx === -1) break;
      const valLen = parseInt(str.substring(i, valColonIdx), 10);
      if (isNaN(valLen)) break;
      res[key] = str.substring(valColonIdx + 1, valColonIdx + 1 + valLen);
      i = valColonIdx + 1 + valLen;
    }
  }
  return res;
}

// Function to safely look up the active nREPL port in the project workspace
function discoverNreplPort(fallback: number): number {
  try {
    const portFilePath = path.join(process.cwd(), '.nrepl-port');
    if (fs.existsSync(portFilePath)) {
      const content = fs.readFileSync(portFilePath, 'utf-8').trim();
      const parsedPort = parseInt(content, 10);
      if (!isNaN(parsedPort)) {
        return parsedPort;
      }
    }
  } catch (e) {
    // Silently fall back if the file is locked or unreadable
  }
  return fallback;
}

// Pi extension entrypoint
export default function initClojureREPLExtension(pi: any) {
  pi.registerTool({
    name: 'eval_clojure',
    description: 'Evaluates Clojure code strings structurally in the active workspace nREPL. Automatically discovers local port configurations. Use this to immediately verify code correctness.',
    parameters: {
      type: 'object',
      properties: {
        code: {
          type: 'string',
          description: 'The valid Clojure expression or function form to evaluate.'
        },
        ns: {
          type: 'string',
          description: 'Optional namespace context in which to evaluate the expression.',
          default: 'user'
        },
        defaultPort: {
          type: 'number',
          description: 'Fallback port if a local `.nrepl-port` file is missing. Defaults to 7888.',
          default: 7888
        }
      },
      required: ['code']
    },


    execute: async (_toolCallId: string, params: { code: string; ns?: string; defaultPort?: number }) => {
      const { code, ns = 'user', defaultPort = 7888 } = params;
      const port = discoverNreplPort(defaultPort);

      return new Promise((resolve) => {
        const client = new net.Socket();
        let responseData = Buffer.alloc(0);
        let resolved = false;

        // Helper function to safely format the response for Pi's UI engine
        const formatResult = (text: string) => {
          return {
            content: [
              {
                type: 'text',
                text: text
              }
            ]
          };
        };

        const finish = (result: ReturnType<typeof formatResult>) => {
          if (!resolved) {
            resolved = true;
            client.destroy();
            resolve(result);
          }
        };

        // Try IPv4 first, fall back to IPv6 localhost
        const tryConnect = (host: string) => {
          client.connect(port, host, () => {
            const msg = {
              op: 'eval',
              code: code,
              ns: ns,
              id: 'pi-agent-eval-' + Math.random().toString(36).substring(2, 7)
            };
            client.write(encodeBencode(msg));
          });
        };

        client.on('data', (data) => {
          responseData = Buffer.concat([responseData, data]);
          const parsed = decodeBencodeDict(responseData);

          // Check for value (success), status done, or error
          const hasValue = parsed.value !== undefined;
          const hasDoneStatus = Array.isArray(parsed.status)
            ? parsed.status.includes('done')
            : typeof parsed.status === 'string' && parsed.status.includes('done');
          const hasEvalError = Array.isArray(parsed.status)
            ? parsed.status.some((s: string) => s.includes('eval-error'))
            : typeof parsed.status === 'string' && parsed.status.includes('eval-error');

          if (hasValue || hasDoneStatus || hasEvalError || parsed.err) {
            if (parsed.err || hasEvalError) {
              finish(formatResult(`[REPL ERROR] ${parsed.err || parsed.value || 'Failed to evaluate form.'}`));
            } else {
              finish(formatResult(`[REPL SUCCESS] => ${parsed.value ?? parsed.status?.join?.(', ') ?? parsed.status}`));
            }
          }
        });

        client.on('error', (err: NodeJS.ErrnoException) => {
          // On IPv4 failure, try IPv6
          if (!resolved && err.code === 'ECONNREFUSED') {
            // If we can't connect on 127.0.0.1, try ::1
            tryConnect('::1');
          } else {
            finish(formatResult(`[CONNECTION ERROR] Could not connect to nREPL on port ${port}. Ensure your Clojure server is spinning up.`));
          }
        });

        setTimeout(() => {
          finish(formatResult(`[TIMEOUT] nREPL on port ${port} did not respond within 5 seconds.`));
        }, 5000);

        tryConnect('127.0.0.1');
      });
    }







  });
}


'use client';

import { useEffect, useState } from 'react';
import { motion } from 'framer-motion';
import { ModalPortal } from '@/components/ui/ModalPortal';
import { PixelButton } from '@/components/ui/PixelButton';
import { API_BASE } from '@/lib/runtime';

interface McpServerConfig {
  name: string;
  type: 'stdio' | 'sse';
  command?: string;
  args?: string[];
  url?: string;
  headers?: Record<string, string>;
}

interface ProjectMcpConfigProps {
  projectId: string;
  projectName: string;
  token: string;
  onClose: () => void;
  onSaved?: () => void;
}

function parseArgs(value: string): string[] {
  return value
    .split(',')
    .map((arg) => arg.trim())
    .filter(Boolean);
}

function parseHeaders(value: string): Record<string, string> {
  const headers: Record<string, string> = {};
  value.split('\n').forEach((line) => {
    const idx = line.indexOf(':');
    if (idx > 0) {
      const key = line.slice(0, idx).trim();
      const val = line.slice(idx + 1).trim();
      if (key) headers[key] = val;
    }
  });
  return headers;
}

function serializeHeaders(headers?: Record<string, string>): string {
  return Object.entries(headers || {})
    .map(([key, value]) => `${key}: ${value}`)
    .join('\n');
}

export function ProjectMcpConfig({
  projectId,
  projectName,
  token,
  onClose,
  onSaved,
}: ProjectMcpConfigProps) {
  const [servers, setServers] = useState<McpServerConfig[]>([]);
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');

  useEffect(() => {
    let active = true;
    (async () => {
      try {
        const res = await fetch(`${API_BASE}/api/projects/${projectId}`, {
          headers: { Authorization: `Bearer ${token}` },
        });
        if (res.ok) {
          const data = await res.json();
          const project = data.project || {};
          const existing = Array.isArray(project.mcpServers)
            ? project.mcpServers
            : [];
          if (active) {
            setServers(
              existing.map((s: any) => ({
                name: s.name || '',
                type: s.type === 'sse' ? 'sse' : 'stdio',
                command: s.command || '',
                args: Array.isArray(s.args) ? s.args : [],
                url: s.url || '',
                headers: s.headers || {},
              }))
            );
          }
        }
      } finally {
        if (active) setLoading(false);
      }
    })();
    return () => {
      active = false;
    };
  }, [projectId, token]);

  const updateServer = (index: number, patch: Partial<McpServerConfig>) => {
    setServers((current) =>
      current.map((server, i) => (i === index ? { ...server, ...patch } : server))
    );
  };

  const handleSave = async () => {
    setSaving(true);
    setError('');
    try {
      const cleaned = servers
        .filter((server) => server.name.trim())
        .map((server) => ({
          name: server.name.trim(),
          type: server.type,
          ...(server.type === 'stdio'
            ? { command: server.command || '', args: server.args || [] }
            : { url: server.url || '', headers: server.headers || {} }),
        }));
      const res = await fetch(`${API_BASE}/api/projects/${projectId}`, {
        method: 'PATCH',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${token}`,
        },
        body: JSON.stringify({ mcp_servers: cleaned }),
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        throw new Error(data.message || '保存失败');
      }
      onSaved?.();
      onClose();
    } catch (e) {
      setError(e instanceof Error ? e.message : '保存失败');
    } finally {
      setSaving(false);
    }
  };

  return (
    <ModalPortal>
      <motion.div
        initial={{ opacity: 0 }}
        animate={{ opacity: 1 }}
        exit={{ opacity: 0 }}
        className="fixed inset-0 z-[200] flex items-center justify-center bg-pixel-black/50 p-4"
        role="dialog"
        aria-modal="true"
        onClick={onClose}
      >
        <motion.div
          initial={{ scale: 0.9, opacity: 0 }}
          animate={{ scale: 1, opacity: 1 }}
          exit={{ scale: 0.9, opacity: 0 }}
          className="flex max-h-[calc(100dvh-2rem)] w-full max-w-5xl flex-col overflow-hidden border-8 border-pixel-black bg-pixel-white"
          style={{ boxShadow: '8px 8px 0px 0px #101010' }}
          onClick={(event) => event.stopPropagation()}
        >
          <div className="flex shrink-0 items-center justify-between border-b-4 border-pixel-black bg-pixel-blue px-5 py-3">
            <h2 className="font-pixel text-lg text-pixel-white">🔌 项目 MCP 配置</h2>
            <button
              onClick={onClose}
              className="font-pixel text-2xl text-pixel-white hover:text-pixel-yellow"
            >
              ×
            </button>
          </div>

          <div className="min-h-0 flex-1 overflow-y-auto p-5">
            <p className="mb-4 font-pixel text-xs text-pixel-black/60">
              {projectName} · 项目级 MCP 服务器，该项目的所有 workflow 节点共享。
            </p>
            {error && (
              <div className="mb-3 border-4 border-pixel-red bg-pixel-red/10 px-3 py-2 font-pixel text-xs text-pixel-red">
                {error}
              </div>
            )}
            {loading ? (
              <div className="py-8 text-center font-pixel text-pixel-black/50">加载中...</div>
            ) : (
              <div className="grid gap-4 md:grid-cols-2">
                {servers.map((server, index) => (
                  <div
                    key={index}
                    className="space-y-3 border-4 border-pixel-black p-3"
                  >
                    <div className="flex items-center justify-between">
                      <span className="font-pixel text-xs text-pixel-black/60">
                        MCP #{index + 1}
                      </span>
                      <button
                        type="button"
                        onClick={() =>
                          setServers((current) =>
                            current.filter((_, i) => i !== index)
                          )
                        }
                        className="border-2 border-pixel-red px-2 py-1 font-pixel text-xs text-pixel-red hover:bg-pixel-red hover:text-white"
                      >
                        删除
                      </button>
                    </div>
                    <div className="flex gap-3">
                      <div className="flex-1">
                        <label className="mb-1 block font-pixel text-xs text-pixel-black/60">
                          名称 *
                        </label>
                        <input
                          type="text"
                          value={server.name}
                          onChange={(e) =>
                            updateServer(index, { name: e.target.value })
                          }
                          className="w-full border-4 border-pixel-black bg-pixel-white px-3 py-2 font-pixel text-xs"
                          placeholder="mysql"
                        />
                      </div>
                      <div className="w-28">
                        <label className="mb-1 block font-pixel text-xs text-pixel-black/60">
                          类型
                        </label>
                        <select
                          value={server.type}
                          onChange={(e) =>
                            updateServer(index, {
                              type: e.target.value as 'stdio' | 'sse',
                            })
                          }
                          className="w-full border-4 border-pixel-black bg-pixel-white px-3 py-2 font-pixel text-xs"
                        >
                          <option value="stdio">stdio</option>
                          <option value="sse">sse</option>
                        </select>
                      </div>
                    </div>
                    {server.type === 'stdio' ? (
                      <>
                        <div>
                          <label className="mb-1 block font-pixel text-xs text-pixel-black/60">
                            启动命令 *
                          </label>
                          <input
                            type="text"
                            value={server.command || ''}
                            onChange={(e) =>
                              updateServer(index, { command: e.target.value })
                            }
                            className="w-full border-4 border-pixel-black bg-pixel-white px-3 py-2 font-pixel text-xs"
                            placeholder="/usr/bin/python3 或 npx"
                          />
                        </div>
                        <div>
                          <label className="mb-1 block font-pixel text-xs text-pixel-black/60">
                            参数（逗号分隔）
                          </label>
                          <input
                            type="text"
                            value={(server.args || []).join(', ')}
                            onChange={(e) =>
                              updateServer(index, {
                                args: parseArgs(e.target.value),
                              })
                            }
                            className="w-full border-4 border-pixel-black bg-pixel-white px-3 py-2 font-pixel text-xs"
                            placeholder="server.py, --port, 8080"
                          />
                        </div>
                      </>
                    ) : (
                      <>
                        <div>
                          <label className="mb-1 block font-pixel text-xs text-pixel-black/60">
                            URL *
                          </label>
                          <input
                            type="text"
                            value={server.url || ''}
                            onChange={(e) =>
                              updateServer(index, { url: e.target.value })
                            }
                            className="w-full border-4 border-pixel-black bg-pixel-white px-3 py-2 font-pixel text-xs"
                            placeholder="https://mcp.example.com/sse"
                          />
                        </div>
                        <div>
                          <label className="mb-1 block font-pixel text-xs text-pixel-black/60">
                            请求头（每行 key: value）
                          </label>
                          <textarea
                            value={serializeHeaders(server.headers)}
                            onChange={(e) =>
                              updateServer(index, {
                                headers: parseHeaders(e.target.value),
                              })
                            }
                            rows={2}
                            className="w-full resize-none border-4 border-pixel-black bg-pixel-white px-3 py-2 font-pixel text-xs"
                            placeholder={'Authorization: Bearer xxx'}
                          />
                        </div>
                      </>
                    )}
                  </div>
                ))}
                <button
                  type="button"
                  onClick={() =>
                    setServers((current) => [
                      ...current,
                      {
                        name: '',
                        type: 'stdio',
                        command: '',
                        args: [],
                        url: '',
                        headers: {},
                      },
                    ])
                  }
                  className="w-full border-4 border-dashed border-pixel-black/40 px-3 py-3 font-pixel text-xs text-pixel-black/60 hover:border-pixel-black hover:bg-pixel-yellow/40"
                >
                  + 添加 MCP 服务器
                </button>
              </div>
            )}
          </div>

          <div className="flex shrink-0 justify-end gap-3 border-t-4 border-pixel-black bg-pixel-white px-5 py-3">
            <PixelButton variant="secondary" onClick={onClose}>
              取消
            </PixelButton>
            <PixelButton variant="primary" onClick={() => void handleSave()} disabled={saving || loading}>
              {saving ? '保存中...' : '保存配置'}
            </PixelButton>
          </div>
        </motion.div>
      </motion.div>
    </ModalPortal>
  );
}

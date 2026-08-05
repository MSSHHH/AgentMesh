'use client';

import { useState } from 'react';
import { useRouter } from 'next/navigation';
import { PixelButton } from '@/components/ui/PixelButton';
import { API_BASE } from '@/lib/runtime';

interface RemoteA2ARegisterTabProps {
  token: string | null;
  onRegistered?: () => void;
}

export function RemoteA2ARegisterTab({ token, onRegistered }: RemoteA2ARegisterTabProps) {
  const router = useRouter();
  const [endpoint, setEndpoint] = useState('');
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [apiKey, setApiKey] = useState('');
  const [registering, setRegistering] = useState(false);
  const [error, setError] = useState('');

  const handleRegister = async () => {
    if (!endpoint.trim()) return;
    setRegistering(true);
    setError('');
    try {
      const res = await fetch(`${API_BASE}/api/agents/register-a2a`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${token ?? ''}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          endpoint: endpoint.trim(),
          name: name.trim() || undefined,
          description: description.trim() || undefined,
          apiKey: apiKey.trim() || undefined,
        }),
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        throw new Error(data.message || '注册 A2A Agent 失败');
      }
      onRegistered?.();
      router.push('/my-den');
    } catch (e) {
      setError(e instanceof Error ? e.message : '注册失败');
    } finally {
      setRegistering(false);
    }
  };

  return (
    <div className="space-y-4">
      <div className="border-4 border-pixel-black bg-pixel-white p-4">
        <h2 className="font-pixel text-lg text-pixel-black">🌐 远程 A2A Agent</h2>
        <p className="mt-1 font-pixel text-xs text-pixel-black/60">
          注册一个部署在其他服务器上的 A2A Agent（ADK 2.0 协议）。平台会拉取 AgentCard 校验，注册后即可加入团队作为节点。
        </p>
      </div>

      {error && (
        <div className="border-4 border-pixel-red bg-pixel-red/10 p-3 font-pixel text-xs text-pixel-red">
          {error}
        </div>
      )}

      <div className="space-y-4 border-4 border-pixel-black bg-pixel-white p-5">
        <div>
          <label className="mb-2 block font-pixel text-sm text-pixel-black">
            A2A 端点 URL *
          </label>
          <input
            type="text"
            value={endpoint}
            onChange={(e) => setEndpoint(e.target.value)}
            placeholder="https://your-server.com 或 http://192.168.x.x:8010"
            className="w-full border-4 border-pixel-black bg-pixel-white px-4 py-2 font-pixel text-pixel-black focus:border-pixel-blue focus:outline-none"
          />
          <p className="mt-2 font-pixel text-xs text-pixel-black/55">
            平台会自动拉取该端点的 AgentCard 校验并填入名称与描述。
          </p>
        </div>
        <div>
          <label className="mb-2 block font-pixel text-sm text-pixel-black">
            名称（可选）
          </label>
          <input
            type="text"
            value={name}
            onChange={(e) => setName(e.target.value)}
            className="w-full border-4 border-pixel-black bg-pixel-white px-4 py-2 font-pixel text-pixel-black focus:border-pixel-blue focus:outline-none"
          />
        </div>
        <div>
          <label className="mb-2 block font-pixel text-sm text-pixel-black">
            描述（可选）
          </label>
          <textarea
            value={description}
            onChange={(e) => setDescription(e.target.value)}
            rows={2}
            className="w-full resize-none border-4 border-pixel-black bg-pixel-white px-4 py-2 font-pixel text-pixel-black focus:border-pixel-blue focus:outline-none"
          />
        </div>
        <div>
          <label className="mb-2 block font-pixel text-sm text-pixel-black">
            API Key（可选，端点鉴权用）
          </label>
          <input
            type="password"
            value={apiKey}
            onChange={(e) => setApiKey(e.target.value)}
            className="w-full border-4 border-pixel-black bg-pixel-white px-4 py-2 font-pixel text-pixel-black focus:border-pixel-blue focus:outline-none"
          />
        </div>
        <PixelButton
          className="w-full"
          onClick={() => void handleRegister()}
          disabled={registering || !endpoint.trim()}
        >
          {registering ? '注册中...' : '确认注册'}
        </PixelButton>
      </div>
    </div>
  );
}

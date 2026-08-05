'use client';

import { useCallback, useEffect, useRef, useState } from 'react';
import { useRouter } from 'next/navigation';
import { PixelButton } from '@/components/ui/PixelButton';
import { BackButton } from '@/components/ui/BackButton';
import { useAuthStore } from '@/store/useAuthStore';
import { API_BASE } from '@/lib/runtime';

interface LibrarySkill {
  id: string;
  name: string;
  description: string;
  filename: string;
  size: number;
  archive: boolean;
  version: number;
  updatedAt: string;
}

function formatSize(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  return `${(bytes / 1024).toFixed(1)} KB`;
}

export default function SkillsLibraryPage() {
  const router = useRouter();
  const { token } = useAuthStore();
  const [skills, setSkills] = useState<LibrarySkill[]>([]);
  const [loading, setLoading] = useState(true);
  const [uploading, setUploading] = useState(false);
  const [error, setError] = useState('');
  const [message, setMessage] = useState('');
  const fileInputRef = useRef<HTMLInputElement>(null);

  const load = useCallback(async () => {
    if (!token) return;
    try {
      const res = await fetch(`${API_BASE}/api/skills`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      if (res.ok) {
        const data = await res.json();
        setSkills(data.skills || []);
      }
    } catch {
      setError('加载技能库失败');
    } finally {
      setLoading(false);
    }
  }, [token]);

  useEffect(() => {
    void load();
  }, [load]);

  const handleUpload = async (file: File) => {
    if (!token) return;
    setUploading(true);
    setError('');
    setMessage('');
    try {
      const formData = new FormData();
      formData.append('skill', file);
      const res = await fetch(`${API_BASE}/api/skills`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${token}` },
        body: formData,
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        throw new Error(data.message || '上传失败');
      }
      setMessage(`已上传: ${data.skill?.name || file.name}`);
      await load();
      if (fileInputRef.current) fileInputRef.current.value = '';
    } catch (e) {
      setError(e instanceof Error ? e.message : '上传失败');
    } finally {
      setUploading(false);
    }
  };

  const handleDelete = async (skillId: string) => {
    if (!token) return;
    setError('');
    try {
      const res = await fetch(`${API_BASE}/api/skills/${skillId}`, {
        method: 'DELETE',
        headers: { Authorization: `Bearer ${token}` },
      });
      if (!res.ok) throw new Error('删除失败');
      await load();
    } catch (e) {
      setError(e instanceof Error ? e.message : '删除失败');
    }
  };

  return (
    <div className="mx-auto max-w-4xl p-4">
      <BackButton href="/" />
      <div className="mt-4 border-4 border-pixel-black bg-pixel-white p-5">
        <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
          <div>
            <h1 className="font-pixel text-2xl text-pixel-black">📚 技能库</h1>
            <p className="mt-1 font-pixel text-xs text-pixel-black/60">
              上传 SKILL.md / zip，创建或配置团队时从中选择技能
            </p>
          </div>
          <div className="flex items-center gap-2">
            {(message || error) && (
              <span className={`font-pixel text-xs ${error ? 'text-pixel-red' : 'text-pixel-green'}`}>
                {error || message}
              </span>
            )}
            <input
              ref={fileInputRef}
              type="file"
              accept=".md,.zip"
              className="hidden"
              onChange={(event) => {
                const file = event.target.files?.[0];
                if (file) void handleUpload(file);
              }}
            />
            <PixelButton
              variant="primary"
              onClick={() => fileInputRef.current?.click()}
              disabled={uploading}
            >
              {uploading ? '上传中...' : '📤 上传技能'}
            </PixelButton>
          </div>
        </div>
      </div>

      <div className="mt-4">
        {loading ? (
          <div className="border-4 border-pixel-black bg-pixel-white p-8 text-center">
            <span className="font-pixel text-pixel-black/50">加载中...</span>
          </div>
        ) : skills.length === 0 ? (
          <div className="border-4 border-pixel-black bg-pixel-white p-8 text-center">
            <h3 className="font-pixel text-base text-pixel-black">技能库为空</h3>
            <p className="mt-2 font-pixel text-xs text-pixel-black/60">
              上传第一个 SKILL.md 开始
            </p>
          </div>
        ) : (
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            {skills.map((skill) => (
              <div
                key={skill.id}
                className="border-4 border-pixel-black bg-pixel-white p-4"
                style={{ boxShadow: '4px 4px 0 #101010' }}
              >
                <div className="flex items-start justify-between gap-3">
                  <div className="min-w-0">
                    <h3 className="font-pixel text-sm text-pixel-black break-words">
                      {skill.name}
                    </h3>
                    <p className="mt-1 font-pixel text-xs text-pixel-black/50 break-words">
                      {skill.description || '无描述'}
                    </p>
                  </div>
                  <button
                    type="button"
                    onClick={() => void handleDelete(skill.id)}
                    className="shrink-0 border-2 border-pixel-red px-2 py-1 font-pixel text-[10px] text-pixel-red hover:bg-pixel-red hover:text-white"
                  >
                    删除
                  </button>
                </div>
                <div className="mt-3 flex items-center justify-between border-t-2 border-pixel-black/20 pt-2">
                  <span className="font-mono text-[10px] text-pixel-black/50">
                    {skill.filename} · {formatSize(skill.size)}
                    {skill.archive ? ' · zip' : ''}
                  </span>
                  <span className="font-pixel text-[10px] text-pixel-black/40">
                    v{skill.version}
                  </span>
                </div>
              </div>
            ))}
          </div>
        )}
      </div>

      <div className="mt-6 text-center">
        <PixelButton variant="secondary" onClick={() => router.push('/architectures/create')}>
          去创建团队时选择技能 →
        </PixelButton>
      </div>
    </div>
  );
}

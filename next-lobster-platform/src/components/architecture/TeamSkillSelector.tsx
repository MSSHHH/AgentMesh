'use client';

import { useCallback, useEffect, useState } from 'react';
import type { TeamSkillBinding } from '@/types';
import { API_BASE } from '@/lib/runtime';
import { useAuthStore } from '@/store/useAuthStore';

interface LibrarySkill {
  id: string;
  name: string;
  description: string;
  filename: string;
  size: number;
}

interface NodeOption {
  id: string;
  label: string;
}

interface TeamSkillSelectorProps {
  value: TeamSkillBinding[];
  onChange: (bindings: TeamSkillBinding[]) => void;
  nodeOptions: NodeOption[];
}

export function TeamSkillSelector({ value, onChange, nodeOptions }: TeamSkillSelectorProps) {
  const { token } = useAuthStore();
  const [librarySkills, setLibrarySkills] = useState<LibrarySkill[]>([]);
  const [loading, setLoading] = useState(true);

  const loadLibrary = useCallback(async () => {
    if (!token) return;
    try {
      const res = await fetch(`${API_BASE}/api/skills`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      if (res.ok) {
        const data = await res.json();
        setLibrarySkills(data.skills || []);
      }
    } catch {
      // 技能库加载失败不阻塞
    } finally {
      setLoading(false);
    }
  }, [token]);

  useEffect(() => {
    void loadLibrary();
  }, [loadLibrary]);

  const toggleSkill = (skill: LibrarySkill) => {
    const existing = value.find((b) => b.skillId === skill.id);
    if (existing) {
      onChange(value.filter((b) => b.skillId !== skill.id));
    } else {
      onChange([
        ...value,
        {
          skillId: skill.id,
          name: skill.name,
          description: skill.description,
          nodes: [],
        },
      ]);
    }
  };

  const setNodes = (skillId: string, nodes: string[]) => {
    onChange(
      value.map((b) => (b.skillId === skillId ? { ...b, nodes } : b))
    );
  };

  const isAllNodes = (skillId: string) =>
    value.find((b) => b.skillId === skillId)?.nodes.length === 0;

  return (
    <div className="border-4 border-pixel-black bg-pixel-white p-4">
      <div className="flex items-center justify-between">
        <div>
          <h3 className="font-pixel text-sm text-pixel-black">🧩 团队技能</h3>
          <p className="mt-1 font-pixel text-xs text-pixel-black/60">
            从技能库选择，指定生效节点（默认全部节点）
          </p>
        </div>
        <a
          href="/skills"
          className="border-2 border-pixel-black px-2 py-1 font-pixel text-xs text-pixel-black/60 hover:bg-pixel-black/5"
        >
          管理技能库 →
        </a>
      </div>

      {loading ? (
        <div className="mt-3 font-pixel text-xs text-pixel-black/50">加载技能库...</div>
      ) : librarySkills.length === 0 ? (
        <div className="mt-3 border-4 border-dashed border-pixel-black/30 p-4 text-center">
          <p className="font-pixel text-xs text-pixel-black/50">
            技能库为空，先在 Agent 的技能配置中上传技能
          </p>
        </div>
      ) : (
        <div className="mt-3 space-y-2">
          {librarySkills.map((skill) => {
            const selected = value.some((b) => b.skillId === skill.id);
            return (
              <div
                key={skill.id}
                className={`border-2 border-pixel-black p-3 ${
                  selected ? 'bg-pixel-yellow/20' : ''
                }`}
              >
                <label className="flex cursor-pointer items-start gap-2">
                  <input
                    type="checkbox"
                    checked={selected}
                    onChange={() => toggleSkill(skill)}
                    className="mt-0.5 h-4 w-4 accent-pixel-black"
                  />
                  <div className="min-w-0">
                    <div className="font-pixel text-xs text-pixel-black">
                      {skill.name}
                    </div>
                    <div className="mt-0.5 font-pixel text-[10px] text-pixel-black/50 truncate">
                      {skill.description || skill.filename}
                    </div>
                  </div>
                </label>

                {selected && (
                  <div className="mt-2 border-t-2 border-pixel-black/20 pt-2">
                    <div className="flex items-center gap-3">
                      <label className="flex items-center gap-1 font-pixel text-[10px] text-pixel-black/60">
                        <input
                          type="radio"
                          name={`nodes-${skill.id}`}
                          checked={isAllNodes(skill.id)}
                          onChange={() => setNodes(skill.id, [])}
                          className="accent-pixel-black"
                        />
                        全部节点
                      </label>
                      <label className="flex items-center gap-1 font-pixel text-[10px] text-pixel-black/60">
                        <input
                          type="radio"
                          name={`nodes-${skill.id}`}
                          checked={!isAllNodes(skill.id)}
                          onChange={() =>
                            setNodes(
                              skill.id,
                              nodeOptions.map((n) => n.id)
                            )
                          }
                          className="accent-pixel-black"
                        />
                        指定节点
                      </label>
                    </div>
                    {!isAllNodes(skill.id) && nodeOptions.length > 0 && (
                      <div className="mt-2 flex flex-wrap gap-1">
                        {nodeOptions.map((node) => {
                          const binding = value.find(
                            (b) => b.skillId === skill.id
                          );
                          const checked =
                            binding?.nodes.includes(node.id) ?? false;
                          return (
                            <label
                              key={node.id}
                              className="flex cursor-pointer items-center gap-1 border-2 border-pixel-black px-2 py-1 font-pixel text-[10px]"
                            >
                              <input
                                type="checkbox"
                                checked={checked}
                                onChange={() => {
                                  const current = binding?.nodes ?? [];
                                  const next = checked
                                    ? current.filter((n) => n !== node.id)
                                    : [...current, node.id];
                                  setNodes(skill.id, next);
                                }}
                                className="h-3 w-3 accent-pixel-black"
                              />
                              {node.label || node.id}
                            </label>
                          );
                        })}
                      </div>
                    )}
                  </div>
                )}
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

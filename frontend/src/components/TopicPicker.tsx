import { useEffect, useState } from "react";
import type { ConversationTopic } from "../types";
import "./topicPicker.css";

interface Props {
  sessionId: string;
  topicId?: string;
  topics: ConversationTopic[];
  loading: boolean;
  switching: boolean;
  error?: string | null;
  onRefresh?: () => Promise<void>;
  onSelect: (id: string) => Promise<void>;
  onCreate: (title: string) => Promise<boolean>;
}

export default function TopicPicker({ sessionId, topicId, topics, loading, switching, error, onRefresh, onSelect, onCreate }: Props) {
  const [open, setOpen] = useState(false);
  const [title, setTitle] = useState("");
  const [creating, setCreating] = useState(false);
  const currentTitle = topicId ? topics.find(topic => topic.id === topicId)?.title ?? "当前主题" : "默认主题";
  const options = [{ id: sessionId, title: "默认主题" }, ...topics.filter(topic => topic.id !== sessionId)];

  useEffect(() => { if (topicId) void onRefresh?.(); }, [onRefresh, sessionId, topicId]);

  return <section className="topic-picker" aria-label="选购主题" onKeyDown={event => {
    if (event.key === "Escape") setOpen(false);
  }}>
    <button type="button" aria-expanded={open} aria-controls="shopping-topics" onClick={() => {
      if (!open) void onRefresh?.();
      setOpen(!open);
    }}>切换主题 <strong>{currentTitle}</strong></button>
    {switching && <small role="status">正在读取主题记录…</small>}
    {open && <div id="shopping-topics" className="topic-picker-panel">
      <div className="topic-picker-options">
        {options.map(topic => <button key={topic.id} type="button" aria-pressed={topic.id === (topicId ?? sessionId)}
          disabled={creating} onClick={() => { setOpen(false); void onSelect(topic.id); }}>{topic.title}</button>)}
      </div>
      {loading && <small role="status">正在读取主题列表…</small>}
      {error && <small role="alert">{error}</small>}
      <form onSubmit={async event => {
        event.preventDefault();
        if (creating || !title.trim()) return;
        setCreating(true);
        try {
          if (await onCreate(title.trim())) { setTitle(""); setOpen(false); }
        } finally {
          setCreating(false);
        }
      }}>
        <input aria-label="主题名称" placeholder="主题名称" maxLength={80} value={title} onChange={event => setTitle(event.target.value)} />
        <button type="submit" disabled={creating || switching || !title.trim()}>创建主题</button>
      </form>
    </div>}
  </section>;
}

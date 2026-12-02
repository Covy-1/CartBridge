import { createContext, useCallback, useContext, useEffect, useRef, useState } from "react";
import type { FormEvent, ReactNode } from "react";

export const API_BASE = (import.meta.env.VITE_API_BASE ?? "").replace(/\/$/, "");
const SESSION_PATH = "/commerce/identity/session";
const DEMO_BUYER = import.meta.env.VITE_BUYER_ID || "pao-coder";

type Session = { mode: "demo" | "hmac"; buyer_id: string | null };
type Identity = {
  mode: Session["mode"];
  buyerId: string;
  fetch?: typeof fetch;
  logout?: () => Promise<void>;
  busy?: boolean;
};
const IdentityContext = createContext<Identity>({ mode: "demo", buyerId: DEMO_BUYER });
export const useIdentity = () => useContext(IdentityContext);

async function readSession(response: Response): Promise<Session> {
  if (!response.ok) throw new Error("身份服务暂不可用");
  const session = await response.json();
  if ((session.mode !== "demo" && session.mode !== "hmac") ||
      (session.buyer_id !== null && typeof session.buyer_id !== "string")) {
    throw new Error("身份服务响应无效");
  }
  return session;
}

export function IdentityGate({ children }: { children: ReactNode }) {
  const [session, setSession] = useState<Session>();
  const [unavailable, setUnavailable] = useState(false);
  const [feedback, setFeedback] = useState("");
  const [busy, setBusy] = useState(false);
  const channel = useRef<BroadcastChannel>();
  const revision = useRef(0);

  const refresh = useCallback(async () => {
    const current = ++revision.current;
    setUnavailable(false);
    try {
      const result = await readSession(await fetch(API_BASE + SESSION_PATH, { cache: "no-store" }));
      if (revision.current === current) setSession(result);
    } catch {
      if (revision.current === current) {
        setSession(undefined);
        setUnavailable(true);
      }
    }
  }, []);
  useEffect(() => {
    void refresh();
    const sync = () => { void refresh(); };
    window.addEventListener("focus", sync);
    if (typeof BroadcastChannel !== "undefined") {
      channel.current = new BroadcastChannel("cartbridge.identity");
      channel.current.onmessage = sync;
    }
    return () => {
      revision.current++;
      window.removeEventListener("focus", sync);
      channel.current?.close();
      channel.current = undefined;
    };
  }, [refresh]);

  const signedFetch = useCallback<typeof fetch>(async (input, init) => {
    const response = await fetch(input, { ...init, mode: "same-origin", credentials: "same-origin" });
    if (response.status === 401 || response.status === 403) void refresh();
    return response;
  }, [refresh]);

  async function changeSession(method: "POST" | "DELETE", token?: string) {
    setBusy(true);
    setFeedback("");
    try {
      const response = await fetch(SESSION_PATH, {
        method,
        mode: "same-origin",
        headers: token ? { Authorization: "Bearer " + token } : undefined,
      });
      if (!response.ok) {
        setFeedback(method === "POST" && response.status === 401
          ? "凭证无效或已过期。" : "身份服务暂不可用，请重试。");
        return;
      }
      revision.current++;
      setSession(method === "POST" ? await readSession(response) : { mode: "hmac", buyer_id: null });
      channel.current?.postMessage("changed");
    } catch {
      setFeedback("身份服务暂不可用，请重试。");
    } finally {
      setBusy(false);
    }
  }

  function handleLogin(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const form = event.currentTarget;
    const token = String(new FormData(form).get("credential") || "").trim();
    form.reset();
    if (token) void changeSession("POST", token);
  }

  const buyerId = session?.mode === "demo" ? DEMO_BUYER : session?.buyer_id;
  if (session && buyerId) {
    const identity: Identity = { mode: session.mode, buyerId };
    if (session.mode === "hmac") {
      identity.fetch = signedFetch;
      identity.logout = () => changeSession("DELETE");
      identity.busy = busy;
    }
    return <IdentityContext.Provider key={identity.mode + ":" + identity.buyerId} value={identity}>
      {feedback && <p className="identity-toast" role="alert">{feedback}</p>}
      {children}
    </IdentityContext.Provider>;
  }

  return <main className="identity-screen">
    <section className="identity-card" aria-labelledby="identity-title">
      <h1 id="identity-title">CartBridge 登录</h1>
      {unavailable ? <>
        <p role="alert">暂时无法连接身份服务。</p>
        <button type="button" onClick={() => void refresh()}>重试</button>
      </> : !session ? <p role="status">正在检查登录状态…</p> :
        <form onSubmit={handleLogin} autoComplete="off">
          <label htmlFor="cartbridge-credential">短期登录凭证</label>
          <input id="cartbridge-credential" name="credential" type="password" required autoComplete="off" />
          <button type="submit" disabled={busy}>{busy ? "正在登录…" : "登录"}</button>
          {feedback && <p role="alert">{feedback}</p>}
        </form>}
    </section>
  </main>;
}

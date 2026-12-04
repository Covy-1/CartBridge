import { createContext, useCallback, useContext, useEffect, useRef, useState } from "react";
import type { FormEvent, ReactNode } from "react";

export const API_BASE = (import.meta.env.VITE_API_BASE ?? "").replace(/\/$/, "");
const SESSION_PATH = "/commerce/identity/session";
const REGISTER_PATH = "/commerce/identity/register";
const DEMO_BUYER = import.meta.env.VITE_BUYER_ID || "pao-coder";

type Session = {
  mode: "demo" | "hmac";
  buyer_id: string | null;
  password_enabled?: boolean;
  username?: string | null;
};
type LoginInput = { token: string } | { username: string; password: string };
type Identity = {
  mode: Session["mode"];
  buyerId: string;
  username?: string;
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
      (session.buyer_id !== null && typeof session.buyer_id !== "string") ||
      (session.password_enabled !== undefined && typeof session.password_enabled !== "boolean") ||
      (session.username != null && typeof session.username !== "string")) {
    throw new Error("身份服务响应无效");
  }
  return session;
}

export function IdentityGate({ children }: { children: ReactNode }) {
  const [session, setSession] = useState<Session>();
  const [unavailable, setUnavailable] = useState(false);
  const [feedback, setFeedback] = useState("");
  const [busy, setBusy] = useState(false);
  const [registering, setRegistering] = useState(false);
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

  async function changeSession(action: "login" | "register" | "logout", input?: LoginInput) {
    setBusy(true);
    setFeedback("");
    try {
      const options: RequestInit = { method: action === "logout" ? "DELETE" : "POST", mode: "same-origin" };
      if (input && "token" in input) {
        options.headers = { Authorization: "Bearer " + input.token };
      } else if (input) {
        options.headers = { "Content-Type": "application/json" };
        options.body = JSON.stringify(input);
      }
      const response = await fetch(action === "register" ? REGISTER_PATH : SESSION_PATH, options);
      if (!response.ok) {
        let message = "身份服务暂不可用，请重试。";
        if (input && "token" in input && response.status === 401) {
          message = "凭证无效或已过期。";
        } else if (session?.password_enabled) {
          const body = await response.json().catch(() => null);
          if (typeof body?.detail === "string") message = body.detail;
        }
        setFeedback(message);
        return;
      }
      const next = action === "logout"
        ? { mode: "hmac" as const, buyer_id: null, password_enabled: session?.password_enabled }
        : await readSession(response);
      revision.current++;
      setSession(next);
      setRegistering(false);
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
    const data = new FormData(form);
    if (!session?.password_enabled) {
      const token = String(data.get("credential") || "").trim();
      form.reset();
      if (token) void changeSession("login", { token });
      return;
    }
    const username = String(data.get("username") || "").trim();
    const password = String(data.get("password") || "");
    if (registering && password !== data.get("confirmation")) {
      setFeedback("两次输入的密码不一致。");
      return;
    }
    void changeSession(registering ? "register" : "login", { username, password });
  }

  const buyerId = session?.mode === "demo" ? DEMO_BUYER : session?.buyer_id;
  if (session && buyerId) {
    const identity: Identity = { mode: session.mode, buyerId, username: session.username ?? undefined };
    if (session.mode === "hmac") {
      identity.fetch = signedFetch;
      identity.logout = () => changeSession("logout");
      identity.busy = busy;
    }
    return <IdentityContext.Provider key={identity.mode + ":" + identity.buyerId} value={identity}>
      {feedback && <p className="identity-toast" role="alert">{feedback}</p>}
      {children}
    </IdentityContext.Provider>;
  }

  return <main className="identity-screen">
    <section className="identity-card" aria-labelledby="identity-title">
      <h1 id="identity-title">{registering ? "注册 CartBridge 账号" : "CartBridge 登录"}</h1>
      {unavailable ? <>
        <p role="alert">暂时无法连接身份服务。</p>
        <button type="button" onClick={() => void refresh()}>重试</button>
      </> : !session ? <p role="status">正在检查登录状态…</p> : session.password_enabled ? <>
        <form key={registering ? "register" : "login"} onSubmit={handleLogin}>
          <label htmlFor="cartbridge-username">用户名</label>
          <input id="cartbridge-username" name="username" autoComplete="username" required maxLength={32}
            autoCapitalize="none" spellCheck={false} />
          <label htmlFor="cartbridge-password">密码</label>
          <input id="cartbridge-password" name="password" type="password" required
            autoComplete={registering ? "new-password" : "current-password"}
            aria-describedby={registering ? "cartbridge-password-hint" : undefined} />
          {registering && <>
            <small id="cartbridge-password-hint">使用 15 至 128 个字符。</small>
            <label htmlFor="cartbridge-confirmation">确认密码</label>
            <input id="cartbridge-confirmation" name="confirmation" type="password" required autoComplete="new-password" />
          </>}
          <button type="submit" disabled={busy}>
            {registering ? (busy ? "正在注册…" : "注册并登录") : (busy ? "正在登录…" : "登录")}
          </button>
          {feedback && <p role="alert">{feedback}</p>}
        </form>
        <button type="button" className="identity-switch" disabled={busy} onClick={() => {
          setRegistering(!registering);
          setFeedback("");
        }}>{registering ? "已有账号，返回登录" : "注册账号"}</button>
      </> :
        <form onSubmit={handleLogin} autoComplete="off">
          <label htmlFor="cartbridge-credential">短期登录凭证</label>
          <input id="cartbridge-credential" name="credential" type="password" required autoComplete="off" />
          <button type="submit" disabled={busy}>{busy ? "正在登录…" : "登录"}</button>
          {feedback && <p role="alert">{feedback}</p>}
        </form>}
    </section>
  </main>;
}

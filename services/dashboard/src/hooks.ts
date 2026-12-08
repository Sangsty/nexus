import { useCallback, useEffect, useRef, useState } from "react";
import { listDocuments } from "./api";
import { streamTasks } from "./sse";
import { upsertTask } from "./tasks";
import type { ConnectionState, Doc, Task } from "./types";

const TOKEN_KEY = "nexus.token";
const EMAIL_KEY = "nexus.email";

/**
 * The JWT lives in sessionStorage: it dies with the tab and is not shared across tabs. localStorage
 * would survive restarts but is readable by any script on the page for longer; an httpOnly cookie
 * would be safer still and is the listed next step (it needs a cookie-based session in the gateway).
 */
export function useSession() {
  const [token, setToken] = useState<string | null>(() => sessionStorage.getItem(TOKEN_KEY));
  const [email, setEmail] = useState<string | null>(() => sessionStorage.getItem(EMAIL_KEY));

  const signIn = useCallback((nextToken: string, nextEmail: string) => {
    sessionStorage.setItem(TOKEN_KEY, nextToken);
    sessionStorage.setItem(EMAIL_KEY, nextEmail);
    setToken(nextToken);
    setEmail(nextEmail);
  }, []);

  const signOut = useCallback(() => {
    sessionStorage.removeItem(TOKEN_KEY);
    sessionStorage.removeItem(EMAIL_KEY);
    setToken(null);
    setEmail(null);
  }, []);

  return { token, email, signIn, signOut };
}

/** Live task list for the signed-in user, kept current by the SSE stream. */
export function useTaskStream(token: string | null, onAuthError: () => void) {
  const [tasks, setTasks] = useState<Task[]>([]);
  const [connection, setConnection] = useState<ConnectionState>("connecting");
  const authErrorRef = useRef(onAuthError);
  authErrorRef.current = onAuthError;

  useEffect(() => {
    if (!token) {
      setTasks([]);
      return;
    }
    const controller = new AbortController();
    void streamTasks({
      token,
      signal: controller.signal,
      onTask: (task) => setTasks((list) => upsertTask(list, task)),
      onState: setConnection,
      onAuthError: () => authErrorRef.current(),
    });
    return () => controller.abort(); // closes the HTTP connection; the server sees a disconnect
  }, [token]);

  /** Put a freshly created task on screen immediately; the stream will confirm and update it. */
  const addLocal = useCallback((task: Task) => setTasks((list) => upsertTask(list, task)), []);

  return { tasks, connection, addLocal };
}

export function useDocuments(token: string | null) {
  const [docs, setDocs] = useState<Doc[]>([]);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!token) {
      setDocs([]);
      return;
    }
    let cancelled = false;
    listDocuments(token)
      .then((items) => !cancelled && setDocs(items))
      .catch((e: unknown) => !cancelled && setError(e instanceof Error ? e.message : "Failed to load documents"));
    return () => {
      cancelled = true;
    };
  }, [token]);

  const add = useCallback(
    (doc: Doc) => setDocs((list) => (list.some((d) => d.id === doc.id) ? list : [doc, ...list])),
    [],
  );
  return { docs, error, add };
}

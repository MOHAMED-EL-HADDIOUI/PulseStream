// Auth context: JWT token (localStorage-backed), login/logout.
// The app auth-gates on token presence; a 401 from the API clears the token
// (see api.get) which bounces the user back to /login via RequireAuth.

import { createContext, useCallback, useContext, useMemo, useState } from "react";
import type { ReactNode } from "react";

import * as api from "../api";

interface AuthContextValue {
  token: string | null;
  login: (username: string, password: string) => Promise<void>;
  logout: () => void;
}

const AuthContext = createContext<AuthContextValue | null>(null);

export function AuthProvider({ children }: { children: ReactNode }) {
  const [token, setTokenState] = useState<string | null>(() => api.getToken());

  const login = useCallback(async (username: string, password: string) => {
    const res = await api.login(username, password);
    // api.login persists the token to localStorage already.
    setTokenState(res.access_token);
  }, []);

  const logout = useCallback(() => {
    api.clearToken();
    setTokenState(null);
  }, []);

  const value = useMemo(() => ({ token, login, logout }), [token, login, logout]);

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) throw new Error("useAuth must be used within <AuthProvider>");
  return ctx;
}

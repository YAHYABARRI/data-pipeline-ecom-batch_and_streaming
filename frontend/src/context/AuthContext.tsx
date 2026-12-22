import { createContext, useContext, useEffect, useMemo, useState, type ReactNode } from 'react'
import { authApi } from '../api/services'
import { TOKEN_KEY } from '../api/client'
import type { Role, User } from '../types'

interface AuthContextValue {
  user: User | null
  token: string | null
  isLoading: boolean
  login: (email: string, password: string) => Promise<User>
  register: (payload: { name: string; email: string; password: string; phone?: string; city?: string; address?: string }) => Promise<User>
  logout: () => void
  hasRole: (...roles: Role[]) => boolean
}

const AuthContext = createContext<AuthContextValue | undefined>(undefined)
const USER_KEY = 'northstar_user'

export function AuthProvider({ children }: { children: ReactNode }) {
  const [token, setToken] = useState(() => localStorage.getItem(TOKEN_KEY))
  const [user, setUser] = useState<User | null>(() => {
    const saved = localStorage.getItem(USER_KEY)
    return saved ? JSON.parse(saved) as User : null
  })
  const [isLoading, setIsLoading] = useState(Boolean(token))

  const logout = () => {
    localStorage.removeItem(TOKEN_KEY)
    localStorage.removeItem(USER_KEY)
    setToken(null)
    setUser(null)
  }

  useEffect(() => {
    const expire = () => logout()
    window.addEventListener('northstar:auth-expired', expire)
    if (token) {
      authApi.me()
        .then(({ data }) => {
          setUser(data)
          localStorage.setItem(USER_KEY, JSON.stringify(data))
        })
        .catch(logout)
        .finally(() => setIsLoading(false))
    }
    return () => window.removeEventListener('northstar:auth-expired', expire)
  }, [token])

  const value = useMemo<AuthContextValue>(() => ({
    user,
    token,
    isLoading,
    login: async (email, password) => {
      const { data } = await authApi.login({ email, password })
      localStorage.setItem(TOKEN_KEY, data.access_token)
      localStorage.setItem(USER_KEY, JSON.stringify(data.user))
      setToken(data.access_token)
      setUser(data.user)
      return data.user
    },
    register: async (payload) => {
      const { data } = await authApi.register(payload)
      return data
    },
    logout,
    hasRole: (...roles) => Boolean(user && roles.includes(user.role)),
  }), [isLoading, token, user])

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>
}

export function useAuth() {
  const context = useContext(AuthContext)
  if (!context) throw new Error('useAuth must be used inside AuthProvider')
  return context
}

import { useEffect, useMemo, useState } from 'react'
import { CssBaseline, ThemeProvider } from '@mui/material'
import { BrowserRouter, Navigate, Route, Routes } from 'react-router-dom'

import { ACCESS_TOKEN_KEY } from './api'
import Dashboard from './Dashboard'
import Login from './Login'
import Register from './Register'
import './App.css'
import { createTacticalTheme, type AppThemeMode } from './theme'

const THEME_MODE_STORAGE_KEY = 'traffic_command_theme_mode'

function initialThemeMode(): AppThemeMode {
  try {
    return localStorage.getItem(THEME_MODE_STORAGE_KEY) === 'light' ? 'light' : 'dark'
  } catch {
    return 'dark'
  }
}

function ProtectedDashboard({
  onThemeToggle,
  themeMode,
}: {
  onThemeToggle: () => void
  themeMode: AppThemeMode
}) {
  return localStorage.getItem(ACCESS_TOKEN_KEY)
    ? <Dashboard onThemeToggle={onThemeToggle} themeMode={themeMode} />
    : <Navigate replace to="/login" />
}

/** Application routes keep authentication boundaries out of presentation components. */
export default function App() {
  const [themeMode, setThemeMode] = useState<AppThemeMode>(initialThemeMode)
  const theme = useMemo(() => createTacticalTheme(themeMode), [themeMode])

  useEffect(() => {
    try {
      localStorage.setItem(THEME_MODE_STORAGE_KEY, themeMode)
    } catch {
      // The dashboard remains usable in browsers that block local storage.
    }
  }, [themeMode])

  const toggleTheme = () => {
    setThemeMode((current) => (current === 'dark' ? 'light' : 'dark'))
  }

  return (
    <ThemeProvider theme={theme}>
      <CssBaseline />
      <div className="app-theme-root" data-theme={themeMode}>
        <BrowserRouter>
          <Routes>
            <Route path="/login" element={<Login />} />
            <Route path="/register" element={<Register />} />
            <Route
              path="/dashboard"
              element={<ProtectedDashboard onThemeToggle={toggleTheme} themeMode={themeMode} />}
            />
            <Route path="*" element={<Navigate replace to="/dashboard" />} />
          </Routes>
        </BrowserRouter>
      </div>
    </ThemeProvider>
  )
}

import { createTheme } from '@mui/material/styles'

export type AppThemeMode = 'light' | 'dark'

/**
 * Shared colour system for both the orchestrator and driver surfaces.  The
 * current tactical-dark appearance remains the default; the light palette is
 * a high-contrast operational alternative rather than a separate UI.
 */
export function createTacticalTheme(mode: AppThemeMode) {
  const isDark = mode === 'dark'
  const colours = isDark
    ? {
        background: '#0F172A',
        divider: '#334155',
        inputBorder: '#475569',
        paper: '#1E293B',
        tableHead: '#172235',
        tableHeadText: '#CBD5E1',
        text: '#F8FAFC',
        textSecondary: '#94A3B8',
      }
    : {
        background: '#F3F7FB',
        divider: '#C7D4E3',
        inputBorder: '#94A3B8',
        paper: '#FFFFFF',
        tableHead: '#EAF1F7',
        tableHeadText: '#172235',
        text: '#0F172A',
        textSecondary: '#475569',
      }

  return createTheme({
    palette: {
      mode,
      primary: isDark
        ? { main: '#00E5FF', contrastText: '#06131B' }
        : { main: '#007C91', contrastText: '#FFFFFF' },
      secondary: { main: '#7C3AED' },
      success: { main: isDark ? '#2ECC71' : '#16803D' },
      warning: { main: isDark ? '#F39C12' : '#A85F00' },
      error: { main: isDark ? '#E74C3C' : '#C23B32' },
      background: { default: colours.background, paper: colours.paper },
      divider: colours.divider,
      text: { primary: colours.text, secondary: colours.textSecondary },
    },
    shape: { borderRadius: 10 },
    typography: {
      fontFamily: 'Inter, Roboto, Helvetica, Arial, sans-serif',
      button: { fontWeight: 800, letterSpacing: '0.04em' },
    },
    components: {
      MuiCssBaseline: {
        styleOverrides: {
          body: { backgroundColor: colours.background, color: colours.text },
        },
      },
      MuiPaper: {
        styleOverrides: {
          root: {
            backgroundImage: 'none',
            border: `1px solid ${colours.divider}`,
            boxShadow: 'none',
          },
        },
      },
      MuiButton: {
        styleOverrides: {
          root: { borderRadius: 8 },
        },
      },
      MuiTableCell: {
        styleOverrides: {
          root: { borderBottom: `1px solid ${colours.divider}` },
          head: { backgroundColor: colours.tableHead, color: colours.tableHeadText, fontWeight: 800 },
        },
      },
      MuiOutlinedInput: {
        styleOverrides: {
          notchedOutline: { borderColor: colours.inputBorder },
        },
      },
    },
  })
}

const tacticalTheme = createTacticalTheme('dark')

export default tacticalTheme

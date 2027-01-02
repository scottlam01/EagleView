import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import * as Sentry from '@sentry/react'
import { BrowserRouter } from "react-router-dom";
import './index.css'
import App from './App.tsx'
import { MantineProvider } from '@mantine/core';
import '@mantine/core/styles.css';

// sends errors to Sentry when VITE_SENTRY_DSN is set, and does nothing without it
Sentry.init({
  dsn: import.meta.env.VITE_SENTRY_DSN,
  environment: import.meta.env.MODE,
  // errors only, with no visitor details
  dataCollection: {
    userInfo: false,
    cookies: false,
    httpHeaders: false,
    httpBodies: [],
    urlQueryParams: false,
  },
  // these two add the visitor's language and time zone, and count visits
  integrations: (defaults) => defaults.filter(
    ({ name }) => name !== 'CultureContext' && name !== 'BrowserSession'
  ),
})

// start the app inside index.html, with page addresses and the Mantine look available everywhere
createRoot(document.getElementById('root')!, {
  // reports errors that stop a page from rendering
  onUncaughtError: Sentry.reactErrorHandler(),
}).render(
  <StrictMode>
    <BrowserRouter>
      <MantineProvider>
        <App />
      </MantineProvider>
    </BrowserRouter>
  </StrictMode>
)

import { defineConfig } from 'vite'

export default defineConfig({
  base: '/admin/',
  publicDir: false,
  build: {
    modulePreload: false,
    cssCodeSplit: false,
    rollupOptions: {
      output: { entryFileNames: 'app.js', assetFileNames: 'app[extname]' },
    },
  },
})

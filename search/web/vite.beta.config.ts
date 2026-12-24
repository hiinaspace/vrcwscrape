// Local preview: this branch's page over the live site's public index and thumbnails.
import { defineConfig } from "vite";
import base from "./vite.config";
const live = { target: "https://worldsearch.hiina.space", changeOrigin: true };
export default defineConfig({ ...base, preview: { host: "127.0.0.1", port: 5190, strictPort: true, proxy: { "/data": live, "/thumbs": live } } });

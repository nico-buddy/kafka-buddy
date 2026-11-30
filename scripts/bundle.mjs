import { build } from "esbuild";

// 打成单文件可执行程序，供 plugin 的 bin/ 目录分发。
// 零运行时依赖：string-width 等已内联，用户装完插件直接可用。
await build({
  entryPoints: ["src/cli.ts"],
  bundle: true,
  platform: "node",
  target: "node20",
  outfile: "dist/kafkab",
  // src/cli.ts 顶部已有 shebang，esbuild 会保留，不要再加 banner
});

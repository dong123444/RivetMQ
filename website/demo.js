const languageNames = { powershell: "PowerShell", go: "Go", json: "JSON", sh: "Shell", bash: "Bash", text: "文本" };
for (const code of document.querySelectorAll(".reading pre > code")) {
  const pre = code.parentElement;
  const wrapper = document.createElement("div");
  const tools = document.createElement("div");
  const label = document.createElement("span");
  const button = document.createElement("button");
  const status = document.createElement("p");
  const language = [...code.classList].find(name => name.startsWith("language-"))?.slice(9);
  wrapper.className = "snippet";
  tools.className = "snippet-tools";
  label.textContent = languageNames[language] ?? "示例";
  button.className = "copy-button";
  button.type = "button";
  button.textContent = "复制";
  button.setAttribute("aria-label", `复制${label.textContent}`);
  status.className = "copy-status";
  status.setAttribute("role", "status");
  tools.append(label, button);
  pre.before(wrapper);
  wrapper.append(tools, pre, status);

  button.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(code.textContent);
      status.textContent = "已复制。";
    } catch {
      // 剪贴板不可用时选中当前代码块，便于手动复制。
      const range = document.createRange();
      range.selectNodeContents(code);
      const selection = window.getSelection();
      selection.removeAllRanges();
      selection.addRange(range);
      status.textContent = "已选中，请手动复制。";
    }
  });
}

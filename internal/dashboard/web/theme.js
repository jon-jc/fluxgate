// Applies a saved theme before the first paint. Without one the stylesheet
// follows the system setting, so this file does nothing.
try {
  const theme = localStorage.getItem("fluxgate.dashboard.theme");
  if (theme === "light" || theme === "dark")
    document.documentElement.dataset.theme = theme;
} catch {
  /* Storage is optional. */
}

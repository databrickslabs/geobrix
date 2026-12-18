(function () {
  var theme = "dark";
  try {
    var saved = window.localStorage.getItem("strata-theme");
    if (saved === "light" || saved === "dark") theme = saved;
  } catch (_e) {
    theme = "dark";
  }
  document.documentElement.setAttribute("data-theme", theme);
})();

// The link form of a name the viewer reads: lower case, accents folded, "&" as "and", apostrophes dropped, and every other run of characters that are not
// letters or digits one "-", with none at either end. One rule for the address (#<topic>/<step>), the ?cut= of a shared link, the scripts and the tests.
export function slug(text) {
  return String(text)
    .normalize("NFKD")
    .replace(/[̀-ͯ]/g, "")
    .toLowerCase()
    .replace(/&/g, " and ")
    .replace(/['’]/g, "")
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");
}

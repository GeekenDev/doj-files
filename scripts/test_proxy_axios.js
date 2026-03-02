import axios from "axios";
import { createHash } from "crypto";

const targetUrl =
  "https://akamai-staging.justice.gov/epstein/files/DataSet%209/EFTA00462688.pdf";

function sha256Hex(buffer) {
  return createHash("sha256").update(buffer).digest("hex");
}

async function main() {
  try {
    const response = await axios.get(targetUrl, {
      responseType: "arraybuffer",
      timeout: 60000,
      proxy: {
        protocol: "http",
        host: "localhost",
        port: 8080,
      },
      headers: {
        Accept: "application/pdf",

        Cookie:
          "ga=GA1.1.362349105.1771549226; nmstat=8f38d342-59d1-09e8-87cf-7b85259db154; ak_bmsc=00999C6E70EA3323797C43CD7C8499E7~000000000000000000000000000000~YAAQblUXAmZRslecAQAA7ghxiB5LH5o8SwPQup+mdts5lAqCg3HJ35Z1TA9EXim8neq1I6P1UETjoBCX4AHz4Gj3YZ+TV9/U01SGUR624i6f3wBKu0Dpe6azCxJ6KawKeCwQY++hZm7Nxc6mHN376qD60W7GztXquGEfCJlGYs+JcvuRbdMZ0FCYfwTV7AErwO1CKzvEJvu1bG+mxVJSU3Yjgi7jVNGa6q+uzIG3aklhZyvmacGDMnkN7vCpJ+fqpQgJ9rPn/L6CaHk0Yx0YBUFYXhSguI3tiNFLXHU5VqfpHIAaLD+5TEBeuavITvsIygGJHkS2lim7xBueQ3U/wXTMuNqELigBWbUqXJOYwMRKG2rSPIE+c5e1EgAaf+08TnmJC9UD49nwghJantjpAN3vEPvCG83BiK78uj7k3erskfpvoPSXQUUISn3IQ8kSgSRJjQ2Pl3TC04UgBFH83zMaaymEhBT6shJxmlpSrn7xxjyRqm2aMy7UrhtuxEw=; _ga_CSLL4ZEK4L=GS2.1.s1771814522$o31$g1$t1771816386$j48$l0$h0; justiceGovAgeVerified=true",
        "x-api-key": "my-auth-key-2",
        "User-Agent":
          "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
      },
      validateStatus: () => true,
      maxBodyLength: Infinity,
      maxContentLength: Infinity,
    });

    const contentType = String(
      response.headers["content-type"] || "",
    ).toLowerCase();
    const body = Buffer.isBuffer(response.data)
      ? response.data
      : Buffer.from(response.data ?? []);
    const hash =
      response.status === 200 && contentType.includes("application/pdf")
        ? sha256Hex(body)
        : "";

    console.log("Response Body:");
    console.log(body.toString("utf-8"));
    console.log(`url=${targetUrl}`);
    console.log(`status=${response.status}`);
    console.log(`content_type=${contentType || "unknown"}`);
    console.log(`bytes=${body.length}`);
    console.log(`sha256=${hash}`);
  } catch (error) {
    console.error(
      `proxy_request_error=${
        error instanceof Error ? error.message : String(error)
      }`,
    );
    process.exit(1);
  }
}

main();

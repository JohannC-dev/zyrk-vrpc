import { convexAuthNextjsProxy, nextjsProxyRedirect } from "@/lib/auth";

const protectedPath = /^\/(dashboard|admin)(\/|$)/;

export default convexAuthNextjsProxy(async (request, { isAuthenticated }) => {
  if (protectedPath.test(request.nextUrl.pathname) && !(await isAuthenticated())) {
    return nextjsProxyRedirect(request, "/signin");
  }
});

export const config = { matcher: ["/((?!.*\\..*|_next).*)", "/"] };

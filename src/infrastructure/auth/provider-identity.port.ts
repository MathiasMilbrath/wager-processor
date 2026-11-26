import { CanActivate, ExecutionContext, Injectable, SetMetadata } from '@nestjs/common';

/**
 * EXTENSION POINT FOR AUTHENTICATION (not implemented in this challenge, see ARCHITECTURE.md §4.14).
 *
 * Intended design: an external IdP (Keycloak / Zitadel) issues OIDC client-credentials JWTs to providers; the guard
 * verifies the signature against the IdP JWKS and exposes the authenticated `providerId` through this port, and the
 * controllers then require `command.providerId === identity.providerId`. Health and metrics stay open (@Public).
 */
export interface ProviderIdentity {
  providerId: string;
}

export interface ProviderIdentityPort {
  /** Resolves the authenticated provider of a request, or undefined when unauthenticated. */
  resolve(headers: Record<string, string | string[] | undefined>): Promise<ProviderIdentity | undefined>;
}

export const PROVIDER_IDENTITY = Symbol('PROVIDER_IDENTITY');
export const IS_PUBLIC = 'isPublic';
export const Public = () => SetMetadata(IS_PUBLIC, true);

/** No-op guard: lets everything through. Replace with a guard backed by ProviderIdentityPort to enable authentication. */
@Injectable()
export class NoopAuthGuard implements CanActivate {
  canActivate(_context: ExecutionContext): boolean {
    return true;
  }
}

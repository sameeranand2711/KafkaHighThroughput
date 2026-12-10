# Strong naming and package signing policy

The v1 assembly is not strong-name signed. A strong-name key is an identity and key-governance
commitment, not a security boundary; introducing or changing it after publication can disrupt
consumers that bind to the assembly identity.

Before enabling strong naming, the maintainers should establish:

1. an organization-owned key stored in the release secret manager;
2. rotation and recovery procedures;
3. deterministic CI signing and verification;
4. a compatibility plan for the public key token.

NuGet repository/package signing should be configured independently in the publication pipeline.
Revisit assembly strong naming for a major release or when a documented downstream requirement
appears.

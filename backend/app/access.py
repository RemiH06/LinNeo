"""Quién puede usar las preguntas privadas (S8, RF-07): solo las personas de una lista, con una
sesión de Cloudflare Access verificada aquí mismo.

Cloudflare Access pone delante de /preguntar y /api/ask su inicio de sesión y manda a la API
la cabecera `Cf-Access-Jwt-Assertion`, un JWT firmado por el equipo. No basta con que exista:
si alguien quitara la aplicación de Access o la regla dejara pasar a otros, cualquiera podría
inventar la cabecera. Así que se verifica:

- la firma (RS256) con las llaves públicas del equipo (`https://<equipo>/cdn-cgi/access/certs`),
- la audiencia (`aud`, la etiqueta AUD de la aplicación de Access),
- el emisor (`iss`, el dominio del equipo) y la expiración,
- y que el correo esté en LINNEO_ASK_EMAILS.

Sin LINNEO_ACCESS_TEAM, LINNEO_ACCESS_AUD y LINNEO_ASK_EMAILS no se acepta a nadie: la
configuración incompleta cierra, no abre.
"""

import os

import jwt

TEAM = os.getenv("LINNEO_ACCESS_TEAM", "").strip().removeprefix("https://").rstrip("/")
AUD = os.getenv("LINNEO_ACCESS_AUD", "").strip()
EMAILS = {e.strip().lower() for e in os.getenv("LINNEO_ASK_EMAILS", "").split(",") if e.strip()}
CONFIGURED = bool(TEAM and AUD and EMAILS)

# PyJWKClient guarda las llaves en memoria y solo vuelve a pedirlas si llega un `kid` nuevo.
_jwks = jwt.PyJWKClient(f"https://{TEAM}/cdn-cgi/access/certs", cache_keys=True,
                        lifespan=3600, timeout=10) if CONFIGURED else None


class Denied(Exception):
    pass


def allowed_email(token):
    """El correo de una sesión válida y permitida; si no, Denied (sin decir por qué al cliente)."""
    if not CONFIGURED:
        raise Denied("sin configurar")
    if not token:
        raise Denied("sin sesión")
    try:
        key = _jwks.get_signing_key_from_jwt(token).key
        claims = jwt.decode(token, key, algorithms=["RS256"], audience=AUD,
                            issuer=f"https://{TEAM}", options={"require": ["exp", "iat", "email"]})
    except (jwt.PyJWTError, OSError) as e:
        raise Denied(type(e).__name__) from e
    email = str(claims.get("email", "")).lower()
    if email not in EMAILS:
        raise Denied("correo no permitido")
    return email

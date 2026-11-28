# Zino's Kitchen

Responsive food ordering and catering website.

## Deployment
1. Import this repository into Vercel, framework preset Other.
2. Connect PostgreSQL (e.g. Neon) and set DATABASE_URL using the provider's recommended TLS configuration.
3. Set ADMIN_PASSWORD to a strong unique password in Vercel environment variables. Do not commit secrets. Redeploy.
4. Open /admin.html, sign in, add verified menu items and prices, publish daily availability and configure contact details. Add a licensed chef cooking video via website settings.
5. Test orders and bookings across two devices before launch.

Daily stock is decremented transactionally. Today's menu uses Africa/Lagos time. Customers can reserve meals before the ready time. Future pre-orders and daily meals require separate orders. Soups are whole-litre pre-orders only. Payment and delivery fees are confirmed manually. Catering requests await staff confirmation. Cancellation does not restore stock automatically. No automatic payments, messaging or appointment conflict checking. Configure rate limiting and review privacy/data retention before production.

Hero fallback: stock kitchen photo with animated CSS steam and zoom, not verified jollof cooking footage.

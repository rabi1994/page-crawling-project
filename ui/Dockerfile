FROM nginx:alpine

# Copy custom nginx config
COPY ui/nginx.conf /etc/nginx/conf.d/default.conf

# Copy static UI assets
COPY ui /usr/share/nginx/html

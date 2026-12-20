FROM nginx:alpine

# Copy the simulator HTML file as Nginx's default index page
COPY aventador-sim.html /usr/share/nginx/html/index.html

# Expose HTTP port
EXPOSE 80

CMD ["nginx", "-g", "daemon off;"]

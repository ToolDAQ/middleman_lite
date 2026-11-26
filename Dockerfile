### Created by Dr. Benjamin Richards (b.richards@qmul.ac.uk)

### Download base image from repo
FROM tooldaq/mm_lite:base

### Run the following commands as super user (root):
USER root

RUN cd /opt/ToolFrameworkCore && git pull && git checkout  && make clean && make -j$(nproc) \
    && cd /opt/ToolDAQFramework && git pull && make clean && make -j$(nproc)

# TODO checkout a tag
RUN cd /opt \
    && git clone https://github.com/ToolDAQ/middleman_lite.git ./middleman_lite \
    && cd middleman_lite/ \
    && ln -s /opt ./Dependencies \
    && echo 'export PATH+=:/usr/pgsql-18/bin' >> ./Setup.sh \
    && . ./Setup.sh \
    && make -j$(nproc)

RUN echo "alias cp='cp -i'" >>  /etc/rc.local ;\
    echo "cd /opt/ToolFrameworkCore && git pull && make clean && make -j4" >> /etc/rc.local ;\
    echo "cd /opt/ToolDAQFramework && git pull && make clean && make -j4" >> /etc/rc.local ;\
    echo "cd /opt/middleman_lite && git pull && . Setup.sh && make clean && make -j4" >> /etc/rc.local ;\
    echo 'export LD_LIBRARY_PATH+=:/usr/lib:/opt/ToolFrameworkCore/lib:/opt/ToolDAQFramework/lib:/opt/boost_1_66_0/install/lib:/opt/zeromq-4.0.7/lib:/opt/libpqxx-8.0.2/install/lib' >> /etc/rc.local ;\
    echo "cd /opt/middleman_lite && . Setup.sh && ./main ./AppConfig &> /dev/null &" >> /etc/rc.local ;\
    echo 'disown $!' >> /etc/rc.local ;\
    chmod +x /etc/rc.local

#ENTRYPOINT ["/bin/bash"]
#CMD ["-c",". /etc/rc.local"]
CMD /bin/bash -c '. /etc/rc.local 2>&1 | tee /.rclocal.log'
